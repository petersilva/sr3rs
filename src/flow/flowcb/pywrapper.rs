//
// This file is part of sr3rs a rust implementation of Sarracenia. ( https://metpx.github.io/sarracenia )
// Copyright (C) Peter Silva, 2026
//

use crate::flow::flowcb::FlowCB;
use crate::flow::Worklist;
use crate::message::Message;
use crate::Config;
use async_trait::async_trait;
use lazy_static::lazy_static;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList};
use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::Mutex;

/// What separates entries in `PATH`-style variables: `:` on unix, `;` on
/// windows.  Mirrors Python's `os.pathsep`.
const PATH_LIST_SEPARATOR: char = if cfg!(windows) { ';' } else { ':' };

const MOCK_CONFIG_PY: &str = r#"
import logging

class RustLogHandler(logging.Handler):
    def __init__(self, rust_log_fn):
        super().__init__()
        self.rust_log_fn = rust_log_fn
        self.setFormatter(logging.Formatter('%(message)s'))

    def emit(self, record):
        try:
            msg = self.format(record)
            self.rust_log_fn(record.levelno, record.name, msg)
        except Exception:
            self.handleError(record)

def setup_logging(rust_log_fn):
    root = logging.getLogger()
    for h in list(root.handlers):
        root.removeHandler(h)
    handler = RustLogHandler(rust_log_fn)
    root.addHandler(handler)
    root.setLevel(logging.DEBUG)
    logging.info("Python logging successfully routed to Rust log crate.")

# Lightweight subset of Config used to initialize callbacks in the Rust flow.
class MockConfig:
    def __init__(self, kwargs, options_map):
        self._options_map = options_map
        for k, v in kwargs.items():
            setattr(self, k, v)
        if 'post_baseDir' not in kwargs:
            setattr(self, 'post_baseDir', None)
        if 'logFormat' not in kwargs:
            setattr(self, 'logFormat', '%(asctime)s [%(levelname)s] %(message)s')

    def add_option(self, option, kind='list', default_value=None, all_values=None):
        if option in self._options_map:
            val = self._options_map[option]
            logging.info("MockConfig: add_option found %s in options_map with value %s", option, val)
            if kind == 'list':
                val = [val]
            elif kind == 'set':
                val = set(x.strip() for x in val.split(','))
            elif kind == 'flag':
                val = str(val).lower() in ('true', '1', 'yes')
            elif kind == 'count' or kind == 'int':
                val = int(val)
            setattr(self, option, val)
        else:
            logging.info(
                "MockConfig: add_option did NOT find %s in options_map, using default %s",
                option,
                default_value,
            )
            if not hasattr(self, option):
                setattr(self, option, default_value)
"#;

lazy_static! {
    /// Roots whose partial `sarracenia/` overlay has already been loaded into
    /// `sys.modules`, so a module's top-level code runs at most once per root.
    static ref SEEDED_ROOTS: Mutex<HashSet<PathBuf>> = Mutex::new(HashSet::new());
}

/// Expand a leading `~/`, the same way `set_config_dir_override` does.
fn expand_home(p: &str) -> PathBuf {
    if let Some(rest) = p.strip_prefix("~/") {
        let home = std::env::var("HOME").unwrap_or_else(|_| ".".to_string());
        return PathBuf::from(home).join(rest);
    }
    PathBuf::from(p)
}

/// The directories Python plugins are imported from, highest priority first.
///
///  1. `<config dir>/plugins` -- user and flow-test drop-ins.  This mirrors
///     what Python itself does in `sarracenia/config/__init__.py`, which runs
///     `sys.path.insert(0, get_user_config_dir() + "/plugins")`.
///  2. each entry of `$SR3RS_PYTHON_PLUGINS_DIR`, a list separated by
///     `PATH_LIST_SEPARATOR` (`:` on unix) of directories that
///     *contain* a `sarracenia` package -- typically a `git clone` of the
///     Python sr3 tree, checked out on the branch whose flowcb plugins should
///     run.  Entries are inserted ahead of site-packages, so a checkout wins
///     over an installed `sarracenia`.
///
/// Deliberately not searched: the current working directory, and any path
/// baked in at build time.  `SR3RS_PYTHON_PLUGINS_DIR` names the Python
/// plugins only; native Rust plugins are compiled in (`flowcb::get_plugin`)
/// and have no search path at all.
fn python_plugin_roots() -> Vec<PathBuf> {
    let mut roots: Vec<PathBuf> = Vec::new();

    let user_dir = crate::config::paths::get_user_config_dir().join("plugins");
    if user_dir.is_dir() {
        roots.push(user_dir);
    }

    match std::env::var("SR3RS_PYTHON_PLUGINS_DIR") {
        Ok(value) => {
            for entry in value.split(PATH_LIST_SEPARATOR) {
                let entry = entry.trim();
                if entry.is_empty() {
                    continue;
                }
                let path = expand_home(entry);
                if path.is_dir() {
                    if !roots.contains(&path) {
                        roots.push(path);
                    }
                } else {
                    crate::warn!("$SR3RS_PYTHON_PLUGINS_DIR entry '{}' does not exist, ignoring", entry);
                }
            }
        }
        Err(std::env::VarError::NotPresent) => {}
        Err(e) => crate::warn!("could not read $SR3RS_PYTHON_PLUGINS_DIR: {}", e),
    }

    roots
}

/// Loads every module under `<root>/sarracenia/` into `sys.modules` by absolute
/// path, so that a drop-in directory wins over an installed copy of the package.
///
/// Only *partial* overlays need this: a directory with no `sarracenia/__init__.py`
/// is a namespace portion, and Python's import machinery lets any regular
/// `sarracenia` package found further along `sys.path` beat it, silently.  A
/// root that does ship `sarracenia/__init__.py` is a complete package and wins
/// simply by being earlier on `sys.path`, so it is never seeded.
///
/// Never seed a complete checkout.  Running every module of it up front means
/// executing upstream top-level code that was only ever meant to run on import
/// from inside a flow: measured on the sr3 tree, that starts a live
/// `subscribe/flow_demo` against a real broker and never returns.
///
/// `__init__.py` files are skipped on purpose: parents are imported normally
/// (so the package's own `__init__` still comes from wherever `sys.path` says)
/// and only the leaf modules are overridden.
const SEED_SOURCE: &str = r#"
import importlib, importlib.util, os, sys

def _sr3rs_seed(root):
    base = os.path.join(root, 'sarracenia')
    if not os.path.isdir(base):
        return 0, []
    seeded, skipped = 0, []
    for dirpath, dirs, files in os.walk(base):
        dirs[:] = sorted(d for d in dirs if d != '__pycache__')
        for fn in sorted(files):
            if not fn.endswith('.py') or fn == '__init__.py':
                continue
            full = os.path.join(dirpath, fn)
            dotted = os.path.relpath(full, root)[:-3].replace(os.sep, '.')
            parent, _, name = dotted.rpartition('.')
            try:
                if parent:
                    importlib.import_module(parent)
                spec = importlib.util.spec_from_file_location(dotted, full)
                if spec is None or spec.loader is None:
                    continue
                mod = importlib.util.module_from_spec(spec)
                sys.modules[dotted] = mod
                spec.loader.exec_module(mod)
                if parent:
                    setattr(sys.modules[parent], name, mod)
                seeded += 1
            except BaseException as e:
                sys.modules.pop(dotted, None)
                skipped.append('%s: %s: %s' % (dotted, type(e).__name__, e))
    return seeded, skipped
"#;

/// Put `python_plugin_roots()` on `sys.path` and seed any partial overlays.
/// Idempotent: repeated calls (one per plugin) add nothing twice.
///
/// Returns the roots actually installed, highest priority first, so a load
/// failure can show the user where the search happened.
fn ensure_plugin_path(py: Python) -> PyResult<Vec<PathBuf>> {
    let roots = python_plugin_roots();

    let sys = py.import("sys")?;
    let path = sys.getattr("path")?;
    let existing: Vec<String> = path
        .call_method0("__iter__")?
        .iter()?
        .filter_map(|e| e.ok())
        .filter_map(|e| e.extract::<String>().ok())
        .collect();

    // Insert last-root-first so that roots[0] ends up at sys.path[0].
    for root in roots.iter().rev() {
        let as_str = root.to_string_lossy().to_string();
        if existing.iter().any(|e| e == &as_str) {
            continue;
        }
        path.call_method1("insert", (0usize, as_str))?;
    }

    // Seed lowest priority first so the highest priority overlay is the one
    // left standing in sys.modules.
    let mut seeded = SEEDED_ROOTS.lock().unwrap_or_else(|e| e.into_inner());
    for root in roots.iter().rev() {
        if seeded.contains(root) {
            continue;
        }
        let pkg = root.join("sarracenia");
        if !pkg.is_dir() || pkg.join("__init__.py").is_file() {
            // Not an overlay, or a complete package that wins by path order.
            continue;
        }
        py.run(SEED_SOURCE, None, None)?;
        let seed_fn = py.import("__main__")?.getattr("_sr3rs_seed")?;
        let (count, skipped): (usize, Vec<String>) = seed_fn.call1((root.to_string_lossy().to_string(),))?.extract()?;
        crate::debug!("seeded {} module(s) from python plugin overlay {}", count, root.display());
        for reason in &skipped {
            crate::warn!("python plugin overlay {}: not loaded: {}", root.display(), reason);
        }
        seeded.insert(root.clone());
    }

    Ok(roots)
}

/// Split a configured plugin name into the module to import and the class to
/// instantiate, the way Python's `sarracenia.flowcb.load_library` does.
///
/// ```text
/// foo        -> module foo,           class Foo
/// foo.bar    -> module foo.bar,       class Bar
/// foo.Bar    -> module foo,           class Bar
/// ```
fn split_factory_path(factory_path: &str) -> (String, String) {
    if !factory_path.contains('.') {
        // Python: `classname = factory_path.capitalize()`
        let mut chars = factory_path.chars();
        let capitalized = match chars.next() {
            None => String::new(),
            Some(f) => f.to_uppercase().collect::<String>() + &chars.as_str().to_lowercase(),
        };
        (factory_path.to_string(), capitalized)
    } else {
        let parts: Vec<&str> = factory_path.rsplitn(2, '.').collect();
        let last_part = parts[0];
        let mut chars = last_part.chars();
        let first_char = chars.next();

        if let Some(c) = first_char {
            if c.is_lowercase() {
                // Python: `classname = factory_path.split('.')[-1].capitalize()`
                let capitalized = c.to_uppercase().collect::<String>() + &chars.as_str().to_lowercase();
                (factory_path.to_string(), capitalized)
            } else {
                (parts[1].to_string(), last_part.to_string())
            }
        } else {
            (parts[1].to_string(), last_part.to_string())
        }
    }
}

#[pyfunction]
fn rust_log(level: u32, target: String, msg: String) {
    match level {
        50 | 40 => crate::error!(target: &target, "{}", msg),
        30 => crate::warn!(target: &target, "{}", msg),
        20 => crate::info!(target: &target, "{}", msg),
        10 => crate::debug!(target: &target, "{}", msg),
        _ => crate::trace!(target: &target, "{}", msg),
    }
}

pub struct PyWrapperPlugin {
    name: String,
    instance: PyObject,
}

impl PyWrapperPlugin {
    pub fn new(factory_path: &str, _config: &Config) -> anyhow::Result<Self> {
        let (module_name, class_name) = split_factory_path(factory_path);

        let mut search_roots: Vec<PathBuf> = Vec::new();
        // Python's `load_library` tries `importlib.import_module(packagename)`
        // and only on ModuleNotFoundError retries with the `sarracenia.flowcb.`
        // prefix; both are ordinary `sys.path` searches, and so are ours.
        // Record *both* failures: reporting only the first makes it look as
        // though the prefixed candidate was never tried, when in fact it was
        // tried and also failed.
        let mut attempts: Vec<String> = Vec::new();
        let instance = Python::with_gil(|py| -> PyResult<PyObject> {
            search_roots = ensure_plugin_path(py)?;

            crate::debug!("Loading Python plugin module '{}', class '{}'", module_name, class_name);

            let fallback = format!("sarracenia.flowcb.{}", module_name);
            let module = match py.import(module_name.as_str()) {
                Ok(m) => m,
                Err(first_err) => match py.import(fallback.as_str()) {
                    Ok(m) => m,
                    Err(second_err) => {
                        attempts.push(format!("'{}' -> {}", module_name, first_err));
                        attempts.push(format!("'{}' -> {}", fallback, second_err));
                        // Hand the first failure back as the error proper: it
                        // names what the user actually wrote.
                        return Err(first_err);
                    }
                },
            };

            let class = module.getattr(class_name.as_str())?;

            let mock_module = PyModule::from_code(py, MOCK_CONFIG_PY, "mockconfig.py", "mockconfig")?;

            let rust_log_fn = pyo3::wrap_pyfunction!(rust_log, mock_module)?;
            mock_module.call_method1("setup_logging", (rust_log_fn,))?;

            let mock_class = mock_module.getattr("MockConfig")?;

            let kwargs = PyDict::new(py);
            kwargs.set_item("component", &_config.component)?;
            kwargs.set_item("config", _config.configname.clone().unwrap_or_else(|| "unknown".to_string()))?;
            kwargs.set_item("logLevel", &_config.log_level)?;
            kwargs.set_item(
                "path",
                _config
                    .path
                    .iter()
                    .map(|path| path.to_string_lossy().into_owned())
                    .collect::<Vec<_>>(),
            )?;
            if let Some(pbd) = &_config.post_base_dir {
                kwargs.set_item("post_baseDir", pbd.to_string_lossy().to_string())?;
            }

            let options_map = PyDict::new(py);
            for (k, v) in &_config.options {
                options_map.set_item(k, v)?;
            }

            let options = mock_class.call1((kwargs, options_map))?;

            let instance = class.call1((options,))?;

            Ok(instance.into())
        })
        .map_err(|e| {
            let roots = if search_roots.is_empty() {
                "none".to_string()
            } else {
                search_roots
                    .iter()
                    .map(|p| p.display().to_string())
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            // Say what the variable actually holds.  "Not found" and "not set"
            // are different mistakes and a single catch-all sentence hides the
            // one the user actually made.
            let env = match std::env::var("SR3RS_PYTHON_PLUGINS_DIR") {
                Ok(v) => format!("'{}'", v),
                Err(std::env::VarError::NotPresent) => "<unset>".to_string(),
                Err(other) => format!("<unreadable: {}>", other),
            };
            let tried = if attempts.is_empty() {
                format!("module: '{}' (also tried 'sarracenia.flowcb.{}')", module_name, module_name)
            } else {
                format!("module attempts:\n      {}", attempts.join("\n      "))
            };
            anyhow::anyhow!(
                "python plugin '{}' could not be loaded.\n  \
                 {}\n  \
                 class:  '{}'\n  \
                 searched, highest priority first: {}\n  \
                 $SR3RS_PYTHON_PLUGINS_DIR = {}\n  \
                 error: {:?}",
                factory_path,
                tried,
                class_name,
                roots,
                env,
                e
            )
        })?;

        Ok(Self {
            name: factory_path.to_string(),
            instance,
        })
    }

    fn msg_to_py<'py>(&self, py: Python<'py>, msg: &Message) -> PyResult<&'py PyDict> {
        let dict = PyDict::new(py);
        dict.set_item("baseUrl", &msg.base_url)?;
        dict.set_item("relPath", &msg.rel_path)?;
        dict.set_item("pubTime", msg.pub_time.format("%Y%m%dT%H%M%S.%f").to_string())?;
        if let Some(ack_id) = &msg.ack_id {
            dict.set_item("ack_id", ack_id)?;
        }

        if !msg.file_operation.is_empty() {
            let file_op = PyDict::new(py);
            for (k, v) in &msg.file_operation {
                file_op.set_item(k, v)?;
            }
            dict.set_item("fileOp", file_op)?;
        }

        if !msg.identity.is_empty() {
            let identity = PyDict::new(py);
            for (k, v) in &msg.identity {
                identity.set_item(k, v)?;
            }
            dict.set_item("identity", identity)?;
        }

        for (k, v) in &msg.fields {
            dict.set_item(k, v)?;
        }
        for (k, v) in &msg.delete_on_post {
            dict.set_item(k, v)?;
        }
        Ok(dict)
    }

    fn py_to_msg(&self, dict: &PyDict) -> PyResult<Message> {
        let base_url: String = dict.get_item("baseUrl")?.unwrap().extract()?;
        let rel_path: String = dict.get_item("relPath")?.unwrap().extract()?;
        let mut msg = Message::new(&base_url, &rel_path);

        if let Ok(Some(ack_id)) = dict
            .get_item("ack_id")
            .map(|i| i.map(|x| x.extract::<String>().unwrap_or_default()))
        {
            msg.ack_id = Some(ack_id);
        }

        if let Ok(Some(file_op_obj)) = dict.get_item("fileOp") {
            if let Ok(file_op_dict) = file_op_obj.downcast::<PyDict>() {
                for (k, v) in file_op_dict.iter() {
                    if let (Ok(k_str), Ok(v_str)) = (k.extract::<String>(), v.extract::<String>()) {
                        msg.file_operation.insert(k_str, v_str);
                    }
                }
            }
        }

        if let Ok(Some(id_obj)) = dict.get_item("identity") {
            if let Ok(id_dict) = id_obj.downcast::<PyDict>() {
                for (k, v) in id_dict.iter() {
                    if let (Ok(k_str), Ok(v_str)) = (k.extract::<String>(), v.extract::<String>()) {
                        msg.identity.insert(k_str, v_str);
                    }
                }
            }
        }

        for (k, v) in dict.iter() {
            let k_str: String = k.extract()?;
            if k_str == "pubTime" {
                if let Ok(v_str) = v.extract::<String>() {
                    if let Some(dt) = Message::parse_timestr(&v_str) {
                        msg.pub_time = dt;
                    }
                }
            } else if k_str != "baseUrl" && k_str != "relPath" && k_str != "ack_id" && k_str != "fileOp" && k_str != "identity" {
                if let Ok(v_str) = v.extract::<String>() {
                    if k_str.starts_with("new_") || k_str.starts_with("_") {
                        msg.delete_on_post.insert(k_str, v_str);
                    } else {
                        msg.fields.insert(k_str, v_str);
                    }
                }
            }
        }
        Ok(msg)
    }

    /// Call a Python destination-filename plugin with the current message.
    pub fn destfn(&self, msg: &mut Message) -> anyhow::Result<Option<String>> {
        let (filename, updated) = Python::with_gil(|py| -> PyResult<(Option<String>, Message)> {
            let dict = self.msg_to_py(py, msg)?;
            let result = self.instance.as_ref(py).call_method1("destfn", (dict,))?;
            let filename = if result.is_none() {
                None
            } else {
                Some(result.extract::<String>()?)
            };
            Ok((filename, self.py_to_msg(dict)?))
        })?;

        msg.base_url = updated.base_url;
        msg.rel_path = updated.rel_path;
        msg.pub_time = updated.pub_time;
        msg.fields = updated.fields;
        msg.identity = updated.identity;
        msg.file_operation = updated.file_operation;
        msg.delete_on_post = updated.delete_on_post;
        msg.ack_id = updated.ack_id;

        Ok(filename)
    }

    fn vec_to_py_list<'py>(&self, py: Python<'py>, vec: &[Message]) -> PyResult<&'py PyList> {
        let list = PyList::empty(py);
        for msg in vec {
            list.append(self.msg_to_py(py, msg)?)?;
        }
        Ok(list)
    }

    fn py_list_to_vec(&self, list: &PyAny) -> PyResult<Vec<Message>> {
        let mut vec = Vec::new();
        for item in list.iter()? {
            let dict: &PyDict = item?.downcast()?;
            vec.push(self.py_to_msg(dict)?);
        }
        Ok(vec)
    }
}

fn format_py_exception(py: Python, e: &PyErr) -> String {
    py.import("traceback")
        .and_then(|m| m.call_method1("format_exception", (e,)))
        .and_then(|res| res.extract::<Vec<String>>())
        .map(|lines| lines.join(""))
        .unwrap_or_else(|_| format!("{:?}", e))
}

#[async_trait]
impl FlowCB for PyWrapperPlugin {
    fn name(&self) -> &str {
        &self.name
    }

    async fn on_start(&mut self) -> anyhow::Result<()> {
        crate::info!("PyWrapperPlugin::on_start called for {}", self.name);
        let instance_clone = self.instance.clone();
        let plugin_name = self.name.clone();
        let join_handle: tokio::task::JoinHandle<PyResult<()>> = tokio::task::spawn_blocking(move || {
            Python::with_gil(|py| -> PyResult<()> {
                if instance_clone.as_ref(py).hasattr("on_start")? {
                    if let Err(e) = instance_clone.call_method0(py, "on_start") {
                        let tb = format_py_exception(py, &e);
                        crate::error!("Python on_start exception in plugin {}:\n{}", plugin_name, tb);
                        return Err(e);
                    }
                } else {
                    crate::info!("Python plugin does not have on_start method");
                }
                Ok(())
            })
        });
        join_handle
            .await
            .unwrap()
            .map_err(|e| anyhow::anyhow!("Python plugin error in on_start: {:?}", e))?;
        Ok(())
    }

    async fn after_accept(&self, wl: &mut Worklist) -> anyhow::Result<()> {
        let incoming = std::mem::take(&mut wl.incoming);
        let ok = std::mem::take(&mut wl.ok);
        let rejected = std::mem::take(&mut wl.rejected);
        let failed = std::mem::take(&mut wl.failed);

        let instance_clone = self.instance.clone();
        let plugin_name = self.name.clone();

        let join_handle: tokio::task::JoinHandle<PyResult<(Vec<Message>, Vec<Message>, Vec<Message>, Vec<Message>)>> =
            tokio::task::spawn_blocking(move || {
                Python::with_gil(|py| -> PyResult<(Vec<Message>, Vec<Message>, Vec<Message>, Vec<Message>)> {
                    let locals = PyDict::new(py);
                    py.run("class Worklist:\n  pass", None, Some(locals))?;
                    let wl_class = locals.get_item("Worklist").unwrap();
                    let py_wl = wl_class.expect("Worklist class not found").call0()?;

                    let temp_plugin = PyWrapperPlugin {
                        name: String::new(),
                        instance: py.None(),
                    };

                    py_wl.setattr("incoming", temp_plugin.vec_to_py_list(py, &incoming)?)?;
                    py_wl.setattr("ok", temp_plugin.vec_to_py_list(py, &ok)?)?;
                    py_wl.setattr("rejected", temp_plugin.vec_to_py_list(py, &rejected)?)?;
                    py_wl.setattr("failed", temp_plugin.vec_to_py_list(py, &failed)?)?;

                    if instance_clone.as_ref(py).hasattr("after_accept")? {
                        if let Err(e) = instance_clone.call_method1(py, "after_accept", (py_wl,)) {
                            let tb = format_py_exception(py, &e);
                            crate::error!("Python after_accept exception in plugin {}:\n{}", plugin_name, tb);
                            return Err(e);
                        }
                    }

                    let ret_incoming = temp_plugin.py_list_to_vec(py_wl.getattr("incoming")?)?;
                    let ret_ok = temp_plugin.py_list_to_vec(py_wl.getattr("ok")?)?;
                    let ret_rejected = temp_plugin.py_list_to_vec(py_wl.getattr("rejected")?)?;
                    let ret_failed = temp_plugin.py_list_to_vec(py_wl.getattr("failed")?)?;

                    Ok((ret_incoming, ret_ok, ret_rejected, ret_failed))
                })
            });

        let (new_incoming, new_ok, new_rejected, new_failed) = join_handle
            .await
            .unwrap()
            .map_err(|e| anyhow::anyhow!("Python plugin error: {:?}", e))?;

        wl.incoming = new_incoming;
        wl.ok = new_ok;
        wl.rejected = new_rejected;
        wl.failed = new_failed;

        Ok(())
    }

    async fn after_work(&self, wl: &mut Worklist) -> anyhow::Result<()> {
        let incoming = std::mem::take(&mut wl.incoming);
        let ok = std::mem::take(&mut wl.ok);
        let rejected = std::mem::take(&mut wl.rejected);
        let failed = std::mem::take(&mut wl.failed);

        let instance_clone = self.instance.clone();
        let plugin_name = self.name.clone();

        let join_handle: tokio::task::JoinHandle<PyResult<(Vec<Message>, Vec<Message>, Vec<Message>, Vec<Message>)>> =
            tokio::task::spawn_blocking(move || {
                Python::with_gil(|py| -> PyResult<(Vec<Message>, Vec<Message>, Vec<Message>, Vec<Message>)> {
                    let locals = PyDict::new(py);
                    py.run("class Worklist:\n  pass", None, Some(locals))?;
                    let wl_class = locals.get_item("Worklist").unwrap();
                    let py_wl = wl_class.expect("Worklist class not found").call0()?;

                    let temp_plugin = PyWrapperPlugin {
                        name: String::new(),
                        instance: py.None(),
                    };

                    py_wl.setattr("incoming", temp_plugin.vec_to_py_list(py, &incoming)?)?;
                    py_wl.setattr("ok", temp_plugin.vec_to_py_list(py, &ok)?)?;
                    py_wl.setattr("rejected", temp_plugin.vec_to_py_list(py, &rejected)?)?;
                    py_wl.setattr("failed", temp_plugin.vec_to_py_list(py, &failed)?)?;

                    if instance_clone.as_ref(py).hasattr("after_work")? {
                        if let Err(e) = instance_clone.call_method1(py, "after_work", (py_wl,)) {
                            let tb = format_py_exception(py, &e);
                            crate::error!("Python after_work exception in plugin {}:\n{}", plugin_name, tb);
                            return Err(e);
                        }
                    }

                    let ret_incoming = temp_plugin.py_list_to_vec(py_wl.getattr("incoming")?)?;
                    let ret_ok = temp_plugin.py_list_to_vec(py_wl.getattr("ok")?)?;
                    let ret_rejected = temp_plugin.py_list_to_vec(py_wl.getattr("rejected")?)?;
                    let ret_failed = temp_plugin.py_list_to_vec(py_wl.getattr("failed")?)?;

                    Ok((ret_incoming, ret_ok, ret_rejected, ret_failed))
                })
            });

        let (new_incoming, new_ok, new_rejected, new_failed) = join_handle
            .await
            .unwrap()
            .map_err(|e| anyhow::anyhow!("Python plugin error: {:?}", e))?;

        wl.incoming = new_incoming;
        wl.ok = new_ok;
        wl.rejected = new_rejected;
        wl.failed = new_failed;

        Ok(())
    }

    async fn on_housekeeping(&self) -> anyhow::Result<()> {
        let instance_clone = self.instance.clone();
        let plugin_name = self.name.clone();
        let join_handle: tokio::task::JoinHandle<PyResult<()>> = tokio::task::spawn_blocking(move || {
            Python::with_gil(|py| -> PyResult<()> {
                if instance_clone.as_ref(py).hasattr("on_housekeeping")? {
                    if let Err(e) = instance_clone.call_method0(py, "on_housekeeping") {
                        let tb = format_py_exception(py, &e);
                        crate::error!("Python on_housekeeping exception in plugin {}:\n{}", plugin_name, tb);
                        return Err(e);
                    }
                }
                Ok(())
            })
        });
        join_handle
            .await
            .unwrap()
            .map_err(|e| anyhow::anyhow!("Python plugin error in on_housekeeping: {:?}", e))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    lazy_static::lazy_static! {
        /// `$SR3RS_PYTHON_PLUGINS_DIR` is process-global, so the tests that
        /// write it must not overlap each other.
        static ref ENV_LOCK: Mutex<()> = Mutex::new(());
    }

    #[test]
    fn test_split_factory_path_matches_python_load_library() {
        // Mirrors `sarracenia.flowcb.load_library`: `factory_path.capitalize()`
        // with no dot, `split('.')[-1].capitalize()` when that segment starts
        // lowercase, otherwise `rsplit('.', 1)`.
        assert_eq!(split_factory_path("log"), ("log".to_string(), "Log".to_string()));
        assert_eq!(split_factory_path("foo.bar"), ("foo.bar".to_string(), "Bar".to_string()));
        assert_eq!(
            split_factory_path("filter.pclean_f90"),
            ("filter.pclean_f90".to_string(), "Pclean_f90".to_string())
        );
        assert_eq!(
            split_factory_path("filter.pclean_f90.PClean_F90"),
            ("filter.pclean_f90".to_string(), "PClean_F90".to_string())
        );
        assert_eq!(
            split_factory_path("rename.raw2bulletin"),
            ("rename.raw2bulletin".to_string(), "Raw2bulletin".to_string())
        );
        // str.capitalize() lowercases everything after the first letter, so
        // Python asks for `Myplugin`, not `MyPlugin`.
        assert_eq!(
            split_factory_path("filter.myPlugin"),
            ("filter.myPlugin".to_string(), "Myplugin".to_string())
        );
    }

    #[test]
    fn test_mock_config_add_option_matches_python_default_value_api() {
        Python::with_gil(|py| -> PyResult<()> {
            let module = PyModule::from_code(py, MOCK_CONFIG_PY, "mockconfig.py", "mockconfig")?;
            let mock_class = module.getattr("MockConfig")?;

            let kwargs = PyDict::new(py);
            let options_map = PyDict::new(py);
            options_map.set_item("delay_batches", "3")?;
            let options = mock_class.call1((kwargs, options_map))?;

            let add_option = options.getattr("add_option")?;
            let args = pyo3::types::PyTuple::new(py, ["delay_batches", "count"]);
            let add_kwargs = PyDict::new(py);
            add_kwargs.set_item("default_value", 10)?;
            add_option.call(args, Some(add_kwargs))?;
            assert_eq!(options.getattr("delay_batches")?.extract::<i32>()?, 3);

            let default_args = pyo3::types::PyTuple::empty(py);
            let default_kwargs = PyDict::new(py);
            default_kwargs.set_item("option", "default_batches")?;
            default_kwargs.set_item("kind", "count")?;
            default_kwargs.set_item("default_value", 10)?;
            default_kwargs.set_item("all_values", py.None())?;
            add_option.call(default_args, Some(default_kwargs))?;
            assert_eq!(options.getattr("default_batches")?.extract::<i32>()?, 10);
            Ok(())
        })
        .unwrap();
    }

    #[test]
    fn test_destfn_plugin_can_rename_and_update_message_fields() {
        let plugin = Python::with_gil(|py| -> PyResult<PyWrapperPlugin> {
            let module = pyo3::types::PyModule::from_code(
                py,
                "class Rename:\n    def destfn(self, msg):\n        msg['destfn_called'] = 'yes'\n        return 'renamed.txt'\n",
                "destfn_test.py",
                "destfn_test",
            )?;
            let instance = module.getattr("Rename")?.call0()?;
            Ok(PyWrapperPlugin {
                name: "destfn_test.Rename".to_string(),
                instance: instance.into(),
            })
        })
        .unwrap();

        let mut msg = Message::new("http://host/", "original.txt");
        assert_eq!(plugin.destfn(&mut msg).unwrap().as_deref(), Some("renamed.txt"));
        assert_eq!(msg.fields.get("destfn_called").map(String::as_str), Some("yes"));
    }

    #[test]
    fn test_python_plugin_roots_read_env_var_in_order() {
        let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());

        let dir = tempfile::tempdir().unwrap();
        let a = dir.path().join("a");
        let b = dir.path().join("b");
        let missing = dir.path().join("does_not_exist");
        std::fs::create_dir_all(&a).unwrap();
        std::fs::create_dir_all(&b).unwrap();

        let saved = std::env::var("SR3RS_PYTHON_PLUGINS_DIR");
        std::env::set_var(
            "SR3RS_PYTHON_PLUGINS_DIR",
            format!(
                "{}{}{}{}{}",
                a.display(),
                PATH_LIST_SEPARATOR,
                b.display(),
                PATH_LIST_SEPARATOR,
                missing.display()
            ),
        );

        let roots = python_plugin_roots();

        match saved {
            Ok(v) => std::env::set_var("SR3RS_PYTHON_PLUGINS_DIR", v),
            Err(_) => std::env::remove_var("SR3RS_PYTHON_PLUGINS_DIR"),
        }

        // The config-dir entry may or may not be present and is not ours to
        // assert on; ours must follow it, in order, with the missing one dropped.
        let ours: Vec<&PathBuf> = roots.iter().filter(|r| r.starts_with(dir.path())).collect();
        assert_eq!(ours, vec![&a, &b]);
    }

    #[test]
    fn test_load_failure_names_every_candidate_and_the_raw_env_var() {
        let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());

        // Both of load_library's import attempts must fail.  Pick a module
        // that exists in neither the config plugins dir nor any installed
        // `sarracenia`: naming a real one (like `filter.fdelay`) makes this
        // test pass or fail depending on whether sr3 happens to be pip
        // installed on the machine running it.
        let dir = tempfile::tempdir().unwrap();
        let saved = std::env::var("SR3RS_PYTHON_PLUGINS_DIR");
        std::env::set_var("SR3RS_PYTHON_PLUGINS_DIR", dir.path().to_string_lossy().to_string());

        let err = match PyWrapperPlugin::new("filter.sr3rs_no_such_plugin", &Config::new()) {
            Ok(_) => panic!("expected the plugin load to fail"),
            Err(e) => e,
        };

        match saved {
            Ok(v) => std::env::set_var("SR3RS_PYTHON_PLUGINS_DIR", v),
            Err(_) => std::env::remove_var("SR3RS_PYTHON_PLUGINS_DIR"),
        }

        let msg = format!("{:#}", err);
        assert!(
            msg.contains("'filter.sr3rs_no_such_plugin' ->"),
            "first attempt missing: {}",
            msg
        );
        assert!(
            msg.contains("'sarracenia.flowcb.filter.sr3rs_no_such_plugin' ->"),
            "second attempt missing: {}",
            msg
        );
        assert!(msg.contains("Sr3rs_no_such_plugin"), "class name missing: {}", msg);
        // The variable must be echoed verbatim: "set but pointing nowhere" and
        // "unset" are different mistakes.
        assert!(
            msg.contains(&format!("$SR3RS_PYTHON_PLUGINS_DIR = '{}'", dir.path().display())),
            "raw env var missing: {}",
            msg
        );
    }

    #[test]
    fn test_env_var_root_precedes_an_already_present_sys_path_entry() {
        let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());

        // Stand in for an installed copy: a site-packages entry, or the
        // `__editable__*.pth` a `pip install -e` drops in, already sitting on
        // sys.path before sr3rs ever runs.  A plugin present in both must come
        // from $SR3RS_PYTHON_PLUGINS_DIR.
        let checkout = tempfile::tempdir().unwrap();
        let site = tempfile::tempdir().unwrap();
        let site_str = site.path().to_string_lossy().to_string();

        let saved = std::env::var("SR3RS_PYTHON_PLUGINS_DIR");
        std::env::set_var("SR3RS_PYTHON_PLUGINS_DIR", checkout.path().to_string_lossy().to_string());

        let positions = Python::with_gil(|py| -> Vec<String> {
            let path = py.import("sys").unwrap().getattr("path").unwrap();
            path.call_method1("insert", (0usize, site_str.clone())).unwrap();

            ensure_plugin_path(py).unwrap();

            path.call_method0("__iter__")
                .unwrap()
                .iter()
                .unwrap()
                .filter_map(|e| e.ok())
                .filter_map(|e| e.extract::<String>().ok())
                .collect()
        });

        match saved {
            Ok(v) => std::env::set_var("SR3RS_PYTHON_PLUGINS_DIR", v),
            Err(_) => std::env::remove_var("SR3RS_PYTHON_PLUGINS_DIR"),
        }

        let checkout_str = checkout.path().to_string_lossy().to_string();
        let pos_of = |needle: &str| {
            positions
                .iter()
                .position(|e| e == needle)
                .unwrap_or_else(|| panic!("{} not on sys.path: {:?}", needle, positions))
        };
        let checkout_pos = pos_of(&checkout_str);
        let site_pos = pos_of(&site_str);
        assert!(
            checkout_pos < site_pos,
            "env var root at {} but installed copy at {}: {:?}",
            checkout_pos,
            site_pos,
            positions
        );
    }

    #[test]
    fn test_partial_overlay_wins_over_installed_sarracenia() {
        let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());

        // No `sarracenia/__init__.py`: a namespace portion that would lose to
        // any installed copy unless we seed it.
        let dir = tempfile::tempdir().unwrap();
        let module_file = dir.path().join("sarracenia").join("flowcb").join("sr3rs_test_overlay.py");
        std::fs::create_dir_all(module_file.parent().unwrap()).unwrap();
        std::fs::write(&module_file, "MARKER = 'from_the_overlay'\n").unwrap();

        let saved = std::env::var("SR3RS_PYTHON_PLUGINS_DIR");
        std::env::set_var("SR3RS_PYTHON_PLUGINS_DIR", dir.path().to_string_lossy().to_string());

        let roots = Python::with_gil(|py| ensure_plugin_path(py).unwrap());

        match saved {
            Ok(v) => std::env::set_var("SR3RS_PYTHON_PLUGINS_DIR", v),
            Err(_) => std::env::remove_var("SR3RS_PYTHON_PLUGINS_DIR"),
        }

        assert!(roots.contains(&dir.path().to_path_buf()));

        Python::with_gil(|py| {
            let m = py.import("sarracenia.flowcb.sr3rs_test_overlay").unwrap();
            let marker: String = m.getattr("MARKER").unwrap().extract().unwrap();
            assert_eq!(marker, "from_the_overlay");
            let origin: String = m.getattr("__file__").unwrap().extract().unwrap();
            assert!(PathBuf::from(origin).starts_with(dir.path()));
        });
    }

    #[test]
    fn test_pywrapper_msg_file_op_roundtrip() {
        Python::with_gil(|py| {
            let mut msg = Message::new("file://localhost/", "test_dir");
            msg.file_operation.insert("directory".to_string(), "".to_string());
            msg.identity.insert("method".to_string(), "md5".to_string());
            msg.identity.insert("value".to_string(), "12345".to_string());

            let plugin = PyWrapperPlugin {
                name: "test".to_string(),
                instance: py.None(),
            };
            let py_dict = plugin.msg_to_py(py, &msg).unwrap();

            let roundtrip = plugin.py_to_msg(py_dict).unwrap();

            assert_eq!(roundtrip.file_operation.get("directory"), Some(&"".to_string()));
            assert_eq!(roundtrip.identity.get("method"), Some(&"md5".to_string()));
            assert_eq!(roundtrip.identity.get("value"), Some(&"12345".to_string()));
        });
    }
}
