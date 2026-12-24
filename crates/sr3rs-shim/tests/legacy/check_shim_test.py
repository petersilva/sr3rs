#!/usr/bin/env python3

import json
import sys


# the word BAD in red and Good in green
bad_str = "\x1b[31;1mBAD\x1b[0m"
good_str = "\033[0;32mGood\x1b[0m"
end_result = "\n\n" + "-"*79 + "\n"

bad = 0
good = 0
post_count = {}
tests = -1

# by default run through all and print summary at end.
# with this option, exit on first failed test.

exit_on_bad = (len(sys.argv) >= 3) and sys.argv[2] == 'exit_on_bad'

test_algo = None
test_actual_posts={}
test_post_count = {}
test_expected_alternatives = None
test_actual_events = 0

with open(sys.argv[1], 'r') as log:
    l = log.readlines()
    #print(l)
    for i in l:

        line = i.split()

        # Rust interposer audit lines are deliberately separate from the
        # legacy C logger format. Count only posts accepted by the poster ABI.
        if line and line[0] == 'SR3RS_SHIM_EVENT':
            fields = dict(part.split('=', 1) for part in line[1:] if '=' in part)
            kind = fields.get('kind')
            count = int(fields.get('count', '0'))
            if kind and count > 0:
                print(i)
                for operation in kind.split('+'):
                    test_actual_posts[operation] = test_actual_posts.get(operation, 0) + count
                    post_count[operation] = post_count.get(operation, 0) + count
                test_actual_events += count
            continue
      
        if (i[0] == '+') and line[1] != 'echo':
            print(i)
            continue

        if len(line) < 4:
            continue

        if 'core dumped' in i:
            print ( f"RESULT: {bad_str}! binary crashed. " )
            bad += 1;

        if line[0] == 'RESULT:' :
            print(i)
            if line[1] == 'Good!':
                good += 1
            else:
                bad +=1

            continue

        # sample
        # 2022-12-15 09:54:30,666 [DEBUG] post_broker: amqp://tfeed:<pw>@localhost:5672

        #skip lines like this:
        #  ++ truncate --size=2 ./hoho
        if line[0] == '#test':
            tests += 1
            if test_algo:  # finish previous test...

                if test_expected_alternatives:
                    if any(
                        test_actual_posts == expected and test_actual_events == 1
                        for expected in test_expected_alternatives
                    ):
                        print(
                            f"RESULT: {good_str}! one coalesced post {test_actual_posts} from {test_description}. as expected",
                            end=end_result,
                        )
                        good += 1
                    else:
                        print(
                            f"RESULT: {bad_str}! {test_actual_events} posts {test_actual_posts}, expected one of {test_expected_alternatives} as one post for {test_description}",
                            end=end_result,
                        )
                        bad += 1
                else:
                    if len(test_actual_posts) == 0:
                        if 'comment' in test_post_count:
                            print ( f"RESULT: comment {test_description}", end=end_result)
                            tests -= 1
                        else:
                            print( f"RESULT: {bad_str}! missing expected {test_post_count} for {test_description}", end=end_result)
                            bad += 1

                    for m in test_actual_posts:
                        if m in test_post_count and (test_post_count[m] == test_actual_posts[m]):
                            print(
                                f"RESULT: {good_str}! {test_post_count[m]} {m} posts from {test_description}. as expected", end=end_result)
                            good += 1
                        else:
                            print(
                                f"RESULT: {bad_str}! {test_actual_posts[m]} {m} posts, expected: {test_post_count} for {test_description}", end=end_result)
                            bad += 1

            if bad and exit_on_bad:
                sys.exit(1)

            #print( f"setting: {line} " )
            test_post_count = {}
            test_expected_alternatives = None
            test_actual_events = 0
            test_algo = line[2].split(',')
            test_count = line[1].split(',')
            if len(test_algo) == 1 and '|' in test_algo[0]:
                if len(test_count) != 1:
                    print( f"bad test specification {line} mismatch of count and alternatives. ")
                    continue
                count = int(test_count[0])
                test_expected_alternatives = [
                    {operation: count for operation in alternative.split('+')}
                    for alternative in test_algo[0].split('|')
                ]
            elif len(test_algo) != len(test_count):
                print( f"bad test specification {line} mismatch of count and method. ")
                continue
            else:
                i=0
                while i < len(test_count):
                    test_post_count[test_algo[i]] = int(test_count[i])
                    i+=1

            test_description = ' '.join(line[3:])
            test_actual_count = 0
            test_actual_posts = {}

        if line[2] == "[INFO]" and line[4] == 'published:':
            print(i)
            #           0         1         2         4         5
            #           0         0         0         0      7  0    5
            # 2024-03-01 11:30:09,894 [INFO] shim published: { "pubTime":"20240 ....
            # 2022-12-15 09:54:30,677 [INFO] shim published: 20221215145430.676464601 sftp://peter@localhost /home/peter/Sarracenia/metpx-sr3c/hoho topic=v03.post.home.peter.Sarracenia.metpx-sr3c sum=n,ac837d7b87a8ca12f0343401d66d081d source=tfeed to_clusters=localhost from_cluster=localhost mtime=20221215145430.67089267 atime=20221215145430.658892516 mode=0664 parts=1,5,1,0,0 toto=pig
            message=json.loads( i[47:] )
            #print( f"message is: {message} " )

            if 'fileOp' in message:
                if 'rename' in message['fileOp']:
                    sum_algo='rename'
                else:
                    sum_algo = list(message['fileOp'].keys())[0] 
            else:
                sum_algo = message['identity']['method']

            if sum_algo in test_actual_posts:
                test_actual_posts[sum_algo] += 1
            else:
                test_actual_posts[sum_algo] = 1

            if sum_algo in post_count:
                post_count[sum_algo] += 1
            else:
                post_count[sum_algo] = 1
            test_actual_events += 1


    print(f"posts: {post_count}")

    print(f"RESULT: summary: good: {good}, bad {bad}, total {tests}")

    if bad:
        sys.exit(bad)
    if good < (tests):
        sys.exit(tests - good)

    sys.exit(0)
