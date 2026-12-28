import importlib.util
import tempfile
import unittest
from datetime import date
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from common import ANSWER_FIELDS, now, validate
from model import split_text, classify, merge_answers, GRADE, FORMATS
from prepare import select_latest
from kafka_io import commit, send


def mock_result(grade, fmt):
    return {"answers": {
        "grade": {"choice": grade, "probabilities": {g: float(g == grade) for g in GRADE}},
        "work_format": {"choice": fmt, "probabilities": {f: float(f == fmt) for f in FORMATS}}
    }, "seconds": 0.01, "input_tokens": 12}


class TestSelection(unittest.TestCase):
    def test_sort_then_dedup(self):
        rows = [{"vacancy_id": i, "published_at": date(2024,1,d), "description": s}
                for i,d,s in [(2,2,"same"),(5,2,"same"),(3,3,"oldest?"),(4,1,"unique")]]
        self.assertEqual([r["vacancy_id"] for r in select_latest(rows, 3)], [3,5,4])
    def test_repeat_id_fails(self):
        with self.assertRaises(ValueError):
            select_latest([{"vacancy_id":1,"published_at":date.today(),"description":s} for s in ["a","b"]], 2)


class TestModel(unittest.TestCase):
    def test_chunks_cover_all_text(self):
        text = " ".join(str(i) for i in range(500))
        chunks = split_text(text, 100, 15)
        self.assertGreater(len(chunks), 1)
        self.assertTrue(all(len(c)<=100 for c in chunks))
        merged = chunks[0] + "".join(c[15:] for c in chunks[1:])
        self.assertEqual(merged, text)
        self.assertEqual(split_text(""), [""])

    def test_merge(self):
        parts = [mock_result("senior", "офис"), mock_result("senior", "удалённо"),
                 mock_result("lead", "гибрид")]
        self.assertEqual(merge_answers(parts), {"grade":"senior","work_format":"гибрид"})

    def test_full_and_chunks(self):
        def fake(name, text, questions):
            return mock_result("middle", "удалённо" if "remote" in text else "не указано")
        v = {"name":"Go","description":"x"*6000+" remote"}
        self.assertEqual(classify(v,"full",infer=fake)["chunks"],1)
        result=classify(v,"chunks",infer=fake)
        self.assertGreater(result["chunks"],1)
        self.assertEqual(result["work_format"],"удалённо")


class TestMessages(unittest.TestCase):
    def test_valid_and_invalid(self):
        row={"vacancy_id":1,"grade":"senior","work_format":"офис","model":"laya","answered_at":now()}
        validate("answers",row)
        with self.assertRaises(Exception):
            validate("answers",{**row,"grade":"unknown"})
        with self.assertRaises(Exception):
            validate("answers",{**row,"answered_at":"yesterday"})
        validate("vacancies",{"vacancy_id":1,"name":"Go","description":"X","sent_at":now()})

    def test_commit_error(self):
        class C:
            def commit(self,**kwargs):
                self.kwargs=kwargs
                return [SimpleNamespace(error=None)]
        c=C();commit(c,"msg")
        self.assertEqual(c.kwargs,{"message":"msg","asynchronous":False})
        with self.assertRaises(RuntimeError):
            class Bad:
                def commit(self,**kwargs):
                    return [SimpleNamespace(error="error")]
            commit(Bad(),"msg")

    def test_delivery_callback(self):
        class P:
            def produce(self,topic,key,value,on_delivery):
                on_delivery(None,SimpleNamespace(offset=lambda:0))
            def flush(self,timeout):
                return 0
        row={"vacancy_id":1,"name":"Go","description":"X","sent_at":now()}
        self.assertEqual(send(P(),"vacancies","vacancies",row),0)


@unittest.skipUnless(importlib.util.find_spec("pyiceberg") and importlib.util.find_spec("pyarrow"),"PyIceberg not installed")
class TestIceberg(unittest.TestCase):
    def test_create_append_reopen(self):
        import pyarrow as pa
        from pyiceberg.catalog import load_catalog
        from sink import get_table
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            cat=load_catalog("lab7_test",type="sql",uri=f"sqlite:///{root/'catalog.db'}",warehouse=(root/"warehouse").as_uri())
            cat.create_namespace("lake")
            with patch("sink.ANSWER_TABLE","lake.test_answers"):
                table, schema = get_table(cat)
                row={"vacancy_id":1,"grade":"senior","work_format":"офис","model":"laya","answered_at":now()}
                table.append(pa.Table.from_pylist([row],schema=schema))
                again, _ = get_table(cat)
                self.assertEqual(again.scan().to_arrow().to_pylist(),[row])
                self.assertEqual([f.name for f in again.schema().fields], ANSWER_FIELDS)
