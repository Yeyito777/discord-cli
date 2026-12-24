import io
import unittest
from contextlib import redirect_stderr, redirect_stdout
from unittest.mock import patch

from src import downloading, writing

CH, MSG = "12345678901234567", "12345678901234568"


def message(content, count):
    return {
        "id": MSG,
        "content": content,
        "attachments": [{"id": str(n), "filename": f"{n}.png"} for n in range(1, count + 1)],
    }


class RemoveAttachmentTest(unittest.TestCase):
    def run_edit(self, msg, selection):
        with (
            patch.object(downloading, "_fetch_message", return_value=msg),
            patch.object(writing.api, "keep_attachments") as keep,
            patch.object(writing.api, "edit_message") as edit,
            redirect_stdout(io.StringIO()),
            redirect_stderr(io.StringIO()),
        ):
            try:
                writing.edit([CH, MSG, "--remove-attachment", selection])
            finally:
                self.calls = keep.call_args_list
                edit.assert_not_called()

    def test_keeps_the_others(self):
        self.run_edit(message("hi", 3), "2")
        self.assertEqual(self.calls[0].args, (CH, MSG, ["1", "3"]))

    def test_all(self):
        self.run_edit(message("hi", 2), "all")
        self.assertEqual(self.calls[0].args, (CH, MSG, []))

    def test_refuses_to_empty_a_message(self):
        with self.assertRaisesRegex(RuntimeError, "discord delete"):
            self.run_edit(message("", 1), "1")
        self.assertEqual(self.calls, [])

    def test_bad_numbers(self):
        for selection in ("0", "4", "x"):
            with self.assertRaises(SystemExit):
                self.run_edit(message("hi", 3), selection)
            self.assertEqual(self.calls, [])


if __name__ == "__main__":
    unittest.main()
