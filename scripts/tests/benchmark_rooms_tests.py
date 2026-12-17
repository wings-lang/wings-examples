from contextlib import redirect_stderr
import io
import unittest
from unittest.mock import patch

import benchmark_rooms as rooms


class RoomsBenchmark(unittest.TestCase):
    def test_modes_reject_inapplicable_options_and_unbounded_load(self):
        args = rooms.parse_args(['--mode', 'entry', '--spin-us', '0', '--workers', '1'])
        self.assertEqual((args.binary.name, args.spin_us, args.workers), ('room-entry', 0, 1))
        self.assertEqual(rooms.parse_args(['--workers', '4', '--reactors', '2']).reactors, 2)
        self.assertEqual(rooms.parse_args(['--http-mode', 'local']).workers, 1)
        self.assertEqual(rooms.parse_args(['--http-mode', 'local', '--workers', '2', '--partitions', '2']).partitions, 2)
        for flags in ['--mode entry --rooms 8', '--mode entry --route-messages 4',
                      '--mode node --reactors 1', '--reactors 0', '--workers 1 --reactors 2',
                      '--mode node --spin-us 0', '--mode node --workers 1', '--workers 17',
                      '--mode node --http-mode local', '--http-mode local --workers 2 --reactors 1',
                      '--partitions 0', '--reactors 1 --partitions 2', '--mode node --partitions 1', '--mode entry --partitions 2',
                      '--http-mode local --spin-us 0', '--http-mode local --reactors 2',
                      '--qps 0', '--seconds 61', '--repeat 11', '--concurrency 65']:
            with self.subTest(flags=flags), redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                rooms.parse_args(flags.split())

    def test_metrics_exclude_warmup_samples_and_handle_absent_counters(self):
        def snapshot(count, total):
            point = dict(count=count, sum_ns=total)
            return dict(completed_messages=count, handlers=[], latencies=dict(
                gc_pause=point, execution_slice=point, schedule_delay=point))

        before, after = snapshot(3, 4000), snapshot(5, 10000)
        before.update(allocator_requested_bytes=4096, requests_active=1)
        after.update(allocator_requested_bytes=2048, requests_active=0)
        after['handlers'].append(dict(actor='Room', handler='members', samples=1, sum_ns=400))
        delta = rooms.vm_deltas(before, after)
        self.assertEqual(delta['gc_pause'], dict(samples=2, mean_us=3.0))
        self.assertEqual(delta['Room.members'], dict(samples=1, mean_us=0.4))
        self.assertNotIn('reactor_wake_writes', delta)
        self.assertEqual(delta['gauges']['requests_active'], dict(before=1, after=0, delta=-1))
        self.assertEqual(delta['gauges']['allocator_requested_bytes']['delta'], -2048)
        self.assertIsNone(rooms.vm_deltas(after, after)['execution_slice']['mean_us'])

    def test_recovery_only_accepts_a_correct_member_list(self):
        with patch.object(rooms, 'post', side_effect=['busy', {'int_list': [8, 7]}]) as post:
            self.assertGreaterEqual(rooms.recover(None, '/members', [7, 8]), 0)
            self.assertEqual(post.call_count, 2)
        with patch.object(rooms, 'post', return_value={'int_list': [7]}), self.assertRaises(AssertionError):
            rooms.recover(None, '/members', [7, 8])
