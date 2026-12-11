import json
import subprocess
import unittest
from unittest.mock import patch

from capture_apfs_i24 import capture, log_command, normalize, timestamp


START = timestamp("2026-12-04T11:57:02Z")
END = timestamp("2026-12-04T11:57:04Z")


def row(clock, message):
    return {"timestamp": f"2026-12-04 17:27:{clock}+0530", "eventMessage": message}


def ndjson(*rows):
    return "\n".join(json.dumps(event) for event in (*rows, {"finished": True}))


class ApfsCaptureTests(unittest.TestCase):
    def test_mount_and_seal_are_sanitized_and_utc_aligned(self):
        events, ambiguous = normalize(ndjson(
            row("02.830123", "apfs_log_op_with_proc:3290: disk3s3 mounting volume Fixture Private Name, "
                "requested by: mount_apfs (pid 26703); parent: com.apple.Mobile (pid 26699)"),
            row("02.830679", "authapfs_seal_break:512: disk3s3 integrity protection will be disabled "
                "(from xid: 696969)"),
            row("03.386000", "apfs_log_op_with_proc:3290: disk3s3 mount-complete volume Fixture Private Name, "
                "requested by: mount_apfs (pid 26703); parent: com.apple.Mobile (pid 26699)"),
            row("03.444000", "apfs_log_op_with_proc:3290: disk3s3 unmounting volume Fixture Private Name, "
                "requested by: com.apple.MobileSoftwareUpdate. (pid 26699); parent: launchd (pid 1)"),
        ), "disk3", START, END)
        self.assertFalse(ambiguous)
        self.assertEqual([event["kind"] for event in events],
                         ["mount_start", "seal", "mount_complete", "unmount"])
        self.assertEqual(events[0]["utc"], "2026-12-04T11:57:02.830123Z")
        self.assertEqual(events[0]["epoch_us"], 1_796_385_422_830_123)
        self.assertEqual(events[0]["actor"], "MobileSoftwareUpdate")
        self.assertEqual(events[0]["actor_evidence"], "same_device_and_parent_pid")
        self.assertEqual(events[3]["actor"], "MobileSoftwareUpdate")
        sanitized = json.dumps(events)
        for private in ("Fixture Private Name", "26703", "26699", "696969"):
            self.assertNotIn(private, sanitized)

    def test_actor_requires_the_same_device_and_time_range(self):
        events, ambiguous = normalize(ndjson(
            row("02.830000", "apfs_log_op_with_proc:3290: disk3s3 mounting volume Private A, "
                "requested by: mount_apfs (pid 26703); parent: com.apple.Mobile (pid 26699)"),
            row("03.444000", "apfs_log_op_with_proc:3290: disk30s3 unmounting volume Private B, "
                "requested by: com.apple.MobileSoftwareUpdate (pid 26699)"),
            row("04.000001", "apfs_log_op_with_proc:3290: disk3s3 unmounting volume Private A, "
                "requested by: com.apple.MobileSoftwareUpdate (pid 26699)"),
        ), "disk3", START, END)
        self.assertTrue(ambiguous)
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["actor"], "mount_apfs")

    def test_missing_footer_is_distinct_from_a_complete_empty_capture(self):
        self.assertEqual(normalize(ndjson(), "disk3", START, END), ([], False))
        with self.assertRaisesRegex(ValueError, "missing log footer"):
            normalize("", "disk3", START, END)

    def test_utc_filter_and_failure_do_not_emit_raw_log_text(self):
        command = log_command("disk3", START, END)
        self.assertIn("2026-12-04 11:57:02+0000", command)
        self.assertIn("2026-12-04 11:57:05+0000", command)
        failed = subprocess.CompletedProcess(command, 1, "", "Private process path")
        with patch("capture_apfs_i24.subprocess.run", return_value=failed):
            output = capture("disk3", START, END)
        self.assertFalse(output["capture_complete"])
        self.assertEqual(output["failure"], "log_command_failed")
        self.assertNotIn("Private", json.dumps(output))


if __name__ == "__main__":
    unittest.main()
