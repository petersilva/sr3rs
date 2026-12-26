# Architecture

Documentation of the sr4p architecture.


## Logical/Abstract Development Model

This is a re-implementation of the python package, but in Rust, coded by guided use of various AI,
because that´s what the cool kids are doing these days. I wanted to learn rust, and play with AI... and
this felt natural.

It is mostly dialog where I:

 * Ask the Gemini/CLI to port some small part of functionality from the python package to the rust one.
   Actually, after a while Gemini/CLI got expensive. Switched to Opencode, and using free models.
   Now have a subscription to that. have been using a variety of AI's now.
 * It tries in the working directory, the AI never commits any code.
 * It tell it what is wrong with the result, either pointing it to unit tests or some other
   concrete behaviour.
 * It tries again.
 * Once it has some particular behaviour right, and the unit tests it created all pass, then I commit.
   In the commit, I was initially usually saying "Gemini implemented" or something to that effect, but
   it got tedious and, with small rare exceptions, everything was done by Gemini. Lately, I'm using
   a much wider variety of AI engines with opencode instead of Gemini, so I'm also getting
   more careful about noting the authoring AI. so each commit's log will include a note about 
   which AI was used.
 * Rinse, Lather, Repeat. that's the method.  

The technique is kind of pair programming with the AI. Discuss, have it try, discuss some more, 
generate appropriate tests. when something makes sense, the human commits it.

Also, I have conceptual design discussions with ChatGPT. ChatGPT is the AI that made initial outlines
of the rust plugin architecture. Fed the resulting design documents to Gemini for implementation. That
worked well.

Some incorrect behaviours, I can correct myself, but with only a rudimentary grasp of rust, not very many.
The development method is to build each component using very small configurations, then gradually
expand until a minimum viable component is available, then try the next component.  Working up
to flow tests.  The intent is to get to flow tests, and at least run them correctly.
The log files will be different though, so extensive massage of the flow tests will be needed
for them to correctly report.

Once in a while, I do audits, and correct code with a number of manual changes. For example, the original
python unit tests for messages used incorrect ones, and confused the AI's with contradictory messages,
so re-worked v02 and v03 postformat manually.

## Concrete/Practical Development Method

* See [Installation from Source](install.md#From Source)
* git clone https://github.com/petersilva/Sarracenia-Purpurea sr4p
* cd sr4p
* start up open code: opencode
  have used at least a half-dozen different AI models, and all of them worked reasonably well.
* asking questions about the code.
  * why does such and such a test fail?
  * I have run something locally, and expected some result, but look what I got? Can you explain why?
  * I want to implement a new feature, Lets discuss to make sure we both understand what I mean.
    (iterate until what the AI says sounds like what your want.)
  * I see this behaviour is wrong, can we fix it? (usually AI will devise a unit test to avoid it returning.)
* there is an AGENTS.md that is maintained by the AI and opencode, when it makes changes, commit those
  This is the context for whatever AI is in use.  
* eventually push to the main repo, so it runs all the available tests.

## Incrementing Version

* edit cargo.toml in the root of the tree.
* cargo check --workspace --locked to update cargo.lock.
* commit both.

