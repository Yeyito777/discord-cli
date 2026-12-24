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


class EditAttachmentsTest(unittest.TestCase):
    def run_edit(self, msg, *flags):
        with (
            patch.object(downloading, "_fetch_message", return_value=msg),
            patch.object(writing.api, "set_attachments", return_value={}) as keep,
            patch.object(writing.api, "edit_message") as edit,
            redirect_stdout(io.StringIO()),
            redirect_stderr(io.StringIO()),
        ):
            try:
                writing.edit([CH, MSG, *flags])
            finally:
                self.calls = keep.call_args_list
                edit.assert_not_called()

    def test_keeps_the_others(self):
        self.run_edit(message("hi", 3), "--remove-attachment", "2")
        self.assertEqual(self.calls[0].args, (CH, MSG, ["1", "3"], []))

    def test_all(self):
        self.run_edit(message("hi", 2), "--remove-attachment", "all")
        self.assertEqual(self.calls[0].args, (CH, MSG, [], []))

    def test_refuses_to_empty_a_message(self):
        with self.assertRaisesRegex(RuntimeError, "discord delete"):
            self.run_edit(message("", 1), "--remove-attachment", "1")
        self.assertEqual(self.calls, [])

    def test_swap_works_on_an_image_only_message(self):
        self.run_edit(message("", 2), "--remove-attachment", "1", "--attach", __file__)
        self.assertEqual(self.calls[0].args, (CH, MSG, ["2"], [__file__]))

    def test_attach_keeps_what_is_there(self):
        self.run_edit(message("hi", 1), "--attach", __file__)
        self.assertEqual(self.calls[0].args, (CH, MSG, ["1"], [__file__]))

    def test_upload_is_a_patch_listing_old_and_new(self):
        with patch.object(writing.api, "_request") as request:
            writing.api.set_attachments(CH, MSG, ["777"], [__file__])
        self.assertEqual(request.call_args.args[0], "PATCH")
        body = request.call_args.kwargs["body_bytes"]
        self.assertIn(b'{"attachments": [{"id": "777"}, {"id": 0, "filename": "test_edit_attachments.py"}]}', body)

    def test_bad_numbers(self):
        for selection in ("0", "4", "x"):
            with self.assertRaises(SystemExit):
                self.run_edit(message("hi", 3), "--remove-attachment", selection)
            self.assertEqual(self.calls, [])


if __name__ == "__main__":
    unittest.main()
