import json
import tempfile
import unittest
from pathlib import Path
from window_processor import WindowProcessor,replay
from stream_replay import run


class CheckpointTests(unittest.TestCase):
    def test_every_resume_boundary_equivalent(self):
        data=json.loads((Path(__file__).parent/'examples/checkpoint.json').read_text())
        expected=replay({**data,'checkpoint_after':0})
        for split in range(len(data['events'])+1):
            self.assertEqual(replay({**data,'checkpoint_after':split}),expected)
        self.assertEqual((expected['accepted'],expected['duplicates'],expected['late']),(4,1,1))
        self.assertEqual(sum(w['count'] for w in expected['closed_windows']),4)
        self.assertTrue(expected['finished'])
        self.assertEqual(run(data)['checkpointed_stream'],expected)

    def test_file_recovery_and_watermark_boundary(self):
        with tempfile.TemporaryDirectory() as d:
            path=Path(d)/'checkpoint.json'; p=WindowProcessor(10,3)
            p.accept({'id':'a','timestamp':1,'service':'s','value':2})
            result=p.accept({'id':'b','timestamp':13,'service':'s','value':3})
            self.assertEqual(result['closed'][0]['start'],0)
            p.save(path); restored=WindowProcessor.load(path)
            self.assertEqual(restored.summary(),p.summary())
            self.assertEqual(restored.accept({'id':'c','timestamp':10,'service':'s','value':4})['status'],'accepted')
            self.assertEqual(restored.accept({'id':'d','timestamp':9,'service':'s','value':6})['status'],'late')
            self.assertEqual(len(restored.finish()),1)
            self.assertEqual(restored.finish(),[])
            with self.assertRaises(ValueError):restored.accept({'id':'e','timestamp':99,'service':'s','value':1})

    def test_tampering_and_bounds(self):
        p=WindowProcessor(5,0,max_ids=1); p.accept({'id':'a','timestamp':0,'service':'s','value':1})
        checkpoint=p.checkpoint(); checkpoint['state']['accepted']=2
        with self.assertRaises(ValueError):WindowProcessor.restore(checkpoint)
        with self.assertRaisesRegex(ValueError,'limit'):p.accept({'id':'b','timestamp':1,'service':'s','value':1})


if __name__=='__main__':unittest.main()
