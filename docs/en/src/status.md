
# Project Status

Tracking what is going on in the project.

Got to this point by running flow tests:
 * static, no\_mirror, flakey, restart, dynamic, multi\_static, and partitioned now all pass.
 * ubuntu 24.04 and 26.04
 * on mqtt and amqp 0.91
 * runs all rust built unit tests
 * runs all shim library unit tests (test\_shim\_* imported from metpx-sr3c)

In December 2026, this is passing more tests than the Python implementation, but
there is zero real-world use of sr4p so far.

Now that all these tests are passing, we have a baseline we 
can use for re-factoring and regression testing.


This was initially done using the python version as a crutch:
The python version is patched a bit, described under Testing Method.
   
After the flows were passing, refactors are happenning:
   * python plugin path was hard coded, now it's sensible.
   * python plugin search used to just get ignored. now crashes more appropriately.
   * Rust version now has config option implemented, reducing one python crutch.
   * with the above two taken care, or, can now work on github workflows.


So this was developed using AI.

   * Initially Asked Gemini AI to start coding a rust version, where the forked basically happenned at at v3.02.00
   * Other than AI assistance it is still being developed in small, single purpose, well-explained commits.
   * features added later will require parallel implementation.
   * Almost all development is AI driven, in that a human asks the AI to build something, then there is a dialog
     as it usually has various defects, until the implementation passes tests.
   * Gemini got expensive, so now trying out flint-1.1 with opencode.
   * Exhausted Free flint 1.1, 
   * switched to DeepSeek V4.1 free... it fixed everything in one shot?
   * Switched to MiMo V2.6-Flash Free ... working great too.
   * now using GPT-6 Luna. also great.


## What Should it be Called?

sr4p is kind of a working title. looking for other name:
* reduce potential for confusion with sr3, as they may diverge in future. 
* reduce potential for confusion with bug reports, so a more distinctive name might be better.

### Names

* purpurea 4  ... Sarracenia Purpurea is a common variety of Sarracenia, and it's purplish, or 
  at a stretch, kind of rust/oxide coloured.  I would think the cli being purpurea4 is too long,
  so would shorten to purp4, Unfortunately, there is a social network called purp. Is that confusing?
  backronym availabe: Propagation Using Repeated Publication.

  Downside is that if you call it something without sr, it looses brand recognition from the existing
  product. dunno if it matters.
  
* sr4... just out and out claim to be a successor to sr3. Not sure if that's a bit bold.

* sr4rs... claim to higher versionhood without conflicting with a future version for the python original.

* srp4, srpurp4 ... sarracenia-purpurea 4 ?  Continuity while clearly different.

* I went with sr4p for now... the issure with srp4 is that srp rhymes with sr3, so the potential for 
  confusion is there. So just swap the 4 and the p.

* I still like the idea of purp4 ... 

Other ideas?

## Dreams: Unimplemented New/Divergent Features:

Things that, if implemented, will diverge from python. Not sure if worth doing. thinking about them.

## GUI.

Done. but many more improvements possible. not really divergent, just something the original
does not do.

### vip in all components, rather than just poll.

 * components in passive mode look at the output exchange, and prime their duplicate suppression cache that way.
 * components in passive mode do not perform their gather phase other than looking at the output exchange as just explained.
 * active modes perform the standard gather function for whatever the component does.
 * active mode publishes to the output_exchange.


### A stable ABI for rust plugins?

having a stable ABI for plugins is not very idiomatic rust. I'm still trying to understand. It seems like rust avoids dynamic libraries,
and wants everything to be compiled at once. The current plugin architecture means distributing as source
and compiling the whole application with plugins at once. It's kind of the opposite of what a plugin should be.

### New Configuration File Language.

One of the principal surprises for new users is the configuration file format. The idea of time progressing downward in the file,
without explicit scoping seems to suprise people coming to the format.

The most fashionable format family at the moment is toml. Something based on toml would be interesting.


### Augment/Replace Components by Hierarchical Configuration groupings.

More flexible hiearchy of configurations, so one can copy entire groups for configurations,
such as the examples from the sr3-examples repository and just run them.
Be able to group configs by purpose, e.g. radar/4MSC/shovel/...  radar/4NAVCANADA/shovel/...


## ToDo

 * time interval display format?  sec+usec isn't doing it for me.
 * *show* configuration elements should be in alphabetical order.
 * audits.
   * log rotation?
 * move the pclean plugins into the sr\_insects, so no mods required to sr3 at all.
 * re-factor. I talked it over with Grok, and I think the sender needs re-factoring.
   It re-implements subscription client, differently, from the rest of the subscribers.
   afaict, there is no reason for that, and it contradicts the python design, where sender
   is a child class from subscribe and uses the consumer/subscriber code untouched.
 * tls\_rigour?
 * GUI
    * graphical config methog via right-clicks?
    * right-click Menu over background: New flow, New Connection, New Exchange
 * GUI: manage sr3 (python configuration) also.
 * (worry) processing of link & rename arguments does not feel right. need review and test suite.
   I think it works just well enough to pass the flow tests, but not really correct.
   This was addressed a lot by the shim tests, which now all pass. so not sure this is an issue
   anymore.
 * (intermittent?) in partitioned\_flow, config/subscribe/amqp\_f30 does not show in the ui.
   * I think it is because directory is all variables. it needs to use the resolved version.
   * then it went away... keep it in mind if it happens again. ?
 * re-add nodupe/redis functionality? 

## Testing Method

The pieces needed:

* for rust, it's just the main branch ( https://github.com/petersilva/Sarracenia-Purpurea sr4p/tree/main )
* for flow\_tests, sr\_insects have a pas\_sr4p branch ( https://github.com/MetPX/sr_insects/tree/pas_sr4p )
* for sr3, the sr3\_tolerate\_rust branc needs to be used ( https://github.com/MetPX/sarracenia/compare/development...sr3_tolerate_rust )


check out the pas\_sr4p branch in sr\_insects. If the rust package is installed,
the scripts will notice it and prefer to use it.  


### Changes to sr3 (Python) to run rust flow tests

The existing python implementation had some things that prevent
running rust flow tests. There are two changes that are really needed,
the rest of pas\_sr4p branch is just re-bases from development.
Which flow tests run?

* Flows that have been adjusted to support sr4p: static, flakey, restart, dynamic
* Flows in progress: multi\_static
* all others are not adjusted yet.


#### Config String substitution.

Do not actually need this anymore, as conversion has now been implemented in
the rust version, and the flow tests modified to use it.  Before,
when doing flow\_setup.sh and installing configurations, the conversion logic
would replace 'sr3' with 'sarra' in file paths to find the v2 configs.
when running under rust, you ended up turning 'sr4p' into 'sarrars' and
so looking in ~/.config/sarrars, which failed, so no configurations were
ever converted.  This is fixed by this patch:

   https://github.com/MetPX/sarracenia/commit/d60b16f9de07f488284d35b78a5cb066f4c922a8

   d60b16f9de07f488284d35b78a5cb066f4c922a8

Which uses the value of the appname the python version sets itself.
Should not cause any issues. Should have no effect on any environment
other, especially if no rust is running.


#### Adjusting Pclean to Handle Hardlinks

There are pclean plugins in the dynamic\_flow tests where, which exercises
components to see how they behave with hardlinks, symbolic links, renames,
and file removals.  pclean\_f90 looks for files to propagate to the end
of the chain, then creates one of: a hardlink, a symlink, or rename of
the file. Once those events have propagated to the end, pclean\_f92
will then unlink those files.

The sr4p has support for hardlinks which is not present in the python version.
the pclean routine already created hard links for some files are part of the test
suite, but the python implementation just treated them as normal files.
The rust version, in contrast, creates actual hardlink events.  But the ftp and sftp senders
cannot send them, as there is nothing in the protocol to permit it.

So which directories contain which files changes with sr4p. Changes
to the pclean routines are:

   https://github.com/MetPX/sarracenia/commit/1ac2ca6ce58027acc77443cfa2e9603925e957ec

   and:

   https://github.com/MetPX/sarracenia/commit/bf06960785466df96aa0ae999e493be2dd0e14f4


### Running Python Implementation with the rust supporting branch.

Sometimes you want to compare how the python version runs vs. a rust one.
If no rust package is installed, then flow tests  will default to running 
the python implement (sr3.) You can also explicitly choose the python
version even if the rust one is installed like so:
```shell

  export SR_DEV_APPNAME=sr3

```
will override the presence of the rust implementation and run sr3 
(python) instead. 


# DONE!

Elements already addressed in the current implementation.

 * find out if rmdir events work.
   * the test\_shim suite identified and fixed issues with rmdir. solid now.
 * split rust into distinct crates for reduce dependencies: sr4p, ui, post, and shim.
   * make the running binaries smaller.
   * be able to install without graphic dependencies on some machines.
 * implemented shim library.
 * switched flow tests to use shim library.
 * github building debian and rpm packages.
 * GUI add show button to see resolved configuration.
 * GUI auto layout with barycenter method for much prettier start point.
 * GUI group selection.
 * GUI add exchanges as rhomboids.
 * GUI add storage cylinders with vectors.
 * GUI add external brokers as circles. 
 * GUI add ssh remote configuration management.
 * regex groups (matching $1,$2 in accept statements) 
 * mqtt support done, all tests now pass
 * github actions to run flow tests with both amqp and mqtt.
 * confirmed that amqp connections broken are recovered.
 * confirmed disk retry works (basically.)
 * host state dir... forget what the option is called.
 * GUI change config root, to work with other trees.
 * delete fields present in posted messages.
 * queues declare properly with appropriate uniquifiers.
 * exchanges declared properly.
 * remove password from log messages that post urls.
 * HA failover. vip config setting.
 * --users declare
 * only accepts one pattern, rather than a whole bunch of options.
 * poll works
 * post/cpost/watch works perfectly now, afaict also posts hardlink events.
 * watch/f40  baseUrl file:// 
 * download mirroring tree.
 * default value of mirror is true in all components except subscribe.
 * NEW/STOPPED subscriptions.json created
 * post of a directory posts whole tree.
 * enable and disable actions.
 * edit action.
 * de-duplication in subscriptions.json.
 * refactor to reproduce moth class with mqtt v5 support
 * flowcb plugin architecture. but for now, no dynamic ones.
 * Github Action to publish documentation tree 
 * per component configs (like https://github.com/MetPX/sarracenia/issues/1196 ) pre-populated with built-in ones.
   This is better than python, because the user can override them if they so choose.


 * sr4p view starts up a GUI with a canvas. On the canvas there are:
     * a rectangle for each flow. Default-group flows are under ~/.config/sr4p/<component>/<configuration>.conf; named groups may nest before the component directory (for example ~/.config/sr4p/hpc_mirroring/small/shovel/transfer.conf).
       The sr4p status command separates groups with headings and shows one flow per line.
    * there would be green arrows between rectangles where one flow publishing to a broker and exchange that the other is subscribing to.
    * each rectangle would have its name inside it.
    * the green arrows would be labelled with the consumer side's binding topics on that exchange.
    * when you click on a rectangle, a new dialog with the configuration in it should show up.  It could as simple as a graphical vim editing window.  

Dunno:

 * debug... don't have the per-module debugging logic. 

Notes:

now implemented both native Rust plugins and dynamic Python plugin loading in a highly efficient hybrid architecture!

How the Hybrid Architecture Works:
   1. The user specifies a plugin in a .conf file via flowCallback sarracenia.flowcb.log.Log.
   2. The Rust BaseFlow parses this config and asks flowcb::get\_plugin() for the implementation.
   3. get\_plugin first checks if "log" corresponds to any natively built Rust plugin (like log or sample). If it finds one, it returns the blazing-fast Rust
      implementation natively.
   4. If the plugin isn't recognized (e.g., flowCallback my\_custom\_plugin), get\_plugin automatically falls back to creating a PyWrapperPlugin.
   5. The PyWrapperPlugin spins up the embedded Python interpreter (via PyO3), adds ~/.config/sr3/plugins to the sys.path, loads the .py file, and instantiates the
      Python class just like the original Python Sarracenia!
   6. When the Rust flow loop reaches an execution phase (like after\_accept), it hands off its Rust Worklist to the PyWrapperPlugin. 
   7. The wrapper seamlessly serializes the Worklist and Messages into Python dicts, executes the python plugin off the async runtime thread via
      tokio::task::spawn\_blocking (safely dodging the GIL), and maps the resulting arrays back to standard Rust structs!

This is the ultimate migration strategy—existing users with custom Sarracenia Python plugins won't have to rewrite a single line of code, but the underlying system
gets all the performance and safety benefits of Rust!

## Shim Tests: All Done now!

All of the test\_shim tests imported from metpx-sr3c now pass. 

A lot of issues were found and sorted out by going through the tests.

* The C libraries test runs have errors also, and do not always pass. 
* The C-library has gone through a lot of use, so it's unclear in some situations whether
  the C shim is wrong, the python copy logic is wrong, or the test is wrong, but
* in a some cases here, the test is just wrong, so it's not a simple as "do all the tests pass?"
  it's more about comparing results, and choosing the preferred behaviour.

so had to delve a bit.
Maybe tests all passed on redhat 8, because that was the main deployment platform.

After I noticed a pattern of failures for link contents that were equivalent, I asked
the AI to improve the harness to accept equivalent links. and then tests started
passing. Made this into a PR for the C as well.



### test\_shim\_post.

everything passes clean. no issues.

### test\_shim\_copy\_strip

both sides have the same error:

```
  RESULT: BAD tree differences in 0 files, and 0 links and these other differences: Symbolic links shim_dirA/2nd_file_to_delete and shim_dirB/2nd_file_to_delete differ, 

```
but the thing is, the values in those links... are correct. the tree is different because the link in the source tree points within it,
and the link in the destination tree points within that.

So both used to fail, but are more correct than the test.

### test\_shim\_copy\_mirror

rust result:
```
   RESULT: BAD tree differences in 0 files, and 0 links and these other differences: Symbolic links shim_dirA/2nd_file_to_delete and shim_dirB/2nd_file_to_delete differ, Symbolic links shim_dirA/dirthree/dirtwo/link2four and shim_dirB/dirthree/dirtwo/link2four differ

```

C result:
```

   RESULT: BAD tree differences in 13 files, and 6 links and these other differences: Symbolic links shim_dirA/2nd_file_to_delete and shim_dirB/2nd_file_to_delete differ, Only in shim_dirB: dirone


```
The problem here is that the C version failed to rename a directory (_mv dirone dirthree_), but the rust version succeeded, so it is doing better. 

### test\_shim\_mirror\_mirror\_sftp

The testing harness under rust moves $HOME under a fake tree, so the ~/.ssh config files necessary for
authentication can be made to work with ssh-add \<the key used> to prime the agent so that the test
can run.  

had to force sftp urls to absolute ones.  now passes.

### test\_shim\_copy\_strip\_slash

```
    RESULT: BAD trees have 0 file differences and these other differences: Symbolic links shim_dirA/2nd_file_to_delete and shim_dirB/2nd_file_to_delete differ, Symbolic links shim_dirA/dirthree/dirtwo/link2four and shim_dirB/dirthree/dirtwo/link2four differ

    posts: {'sha512': 14, 'hlink': 1, 'link': 7, 'rename': 7, 'remove': 3, 'directory': 4}
    RESULT: summary: good: 36, bad 1, total 35
```

OK. now got it to the point that it works, but there is still a reported error.
both C and rust versions convert the links in the source tree into relative links in the destination.
These are reported, I think incorrectly, as errors in both C and rust runs.


### test\_shim\_copy\_strip

```

RESULT: BAD trees have 0 file differences and these other differences: Symbolic links shim_dirA/2nd_file_to_delete and shim_dirB/2nd_file_to_delete differ, Symbolic links shim_dirA/dirthree/dirtwo/link2four and shim_dirB/dirthree/dirtwo/link2four differ

posts: {'sha512': 14, 'hlink': 1, 'link': 7, 'rename': 7, 'remove': 3, 'directory': 4}
RESULT: summary: good: 36, bad 1, total 35


```
Again, this is actually a pass, because the links are different but still resolve correctly.

### test\_shim\_copy\_baseDir

works.

### test\_shim\_race\_conditions

works.


## Incompatibilities

### Stuff to fix later.

search path for python modules is currently hard coded to let the tests work.


### delete\_on\_post

In the python implementation, there is a field in messages called *deleteOnPost*  which contains the names of fields
that are to be deleted prior to publishing a message. In the rust implemetnation, it is different, there is a 
separate HashMap so we just omit the single delete\_on\_post HashMap from messages sent.  But that means that all temp 
stuff in messages is m.delete\_on\_post[ 'key' ] = ['value' ] ...   

If a python plugin sets such a field, it needs a mapping when calling it.

* the pywrapper already fixed this I think.


 
