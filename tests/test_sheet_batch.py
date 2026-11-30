import unittest
from unittest import mock

import common as C


class SheetBatchTest(unittest.TestCase):
    def test_one_request_per_chunk_and_retry_on_429(self):
        ok, busy = mock.Mock(status_code=200), mock.Mock(status_code=429)
        with mock.patch.object(C._http, "post", side_effect=[busy, ok, ok]) as post, mock.patch("time.sleep"):
            b = C.SheetBatch("t", "sid")
            b.CHUNK = 3
            for i in range(5):
                b.update(f"X!A{i + 2}:B{i + 2}", [[i, i]])
            self.assertEqual(b.flush(), 5)
        self.assertEqual(post.call_count, 3)                     # 429 → ลองใหม่ 1 ครั้ง ; 5 ช่วง / chunk 3 = 2 คำขอ
        body = post.call_args_list[-1].kwargs["json"]
        self.assertEqual([d["range"] for d in body["data"]], ["X!A5:B5", "X!A6:B6"])
        self.assertEqual(b.data, [])

    def test_empty_flush_sends_nothing(self):
        with mock.patch.object(C._http, "post") as post:
            self.assertEqual(C.SheetBatch("t", "sid").flush(), 0)
        post.assert_not_called()


if __name__ == "__main__":
    unittest.main()
