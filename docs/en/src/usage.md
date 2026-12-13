# Usage

sr3rs is meant to be a drop in replacement for the sr3, the sarracenia implementation, written in Python.

main documentation for that is at https://metpx.github.io/sarracenia/

Behaviours and options defined over there should, in general, work the same in sr3rs.

Differences from the Python implementation:

 * poll:
   * Default *sleep* setting (which sets the polling scheduled\_interval) is 5 seconds. In sr3, it is 0.1 seconds.
   * Default includes *reject .*\.tmp$* (which you can see in poll/default.inc.) In Python, you have to add that yourself.

 * watch:
   * will create hardlinks events when appropriate, where the python version will just generate a regular file event.

