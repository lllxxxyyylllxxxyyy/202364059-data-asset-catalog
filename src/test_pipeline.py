# -*- coding: utf-8 -*-
"""交付前自动测试。作者：刘鑫宇 202364059。"""
from pathlib import Path
import pandas as pd

ROOT=Path(__file__).resolve().parents[1]

def test_outputs():
    rules=pd.read_csv(ROOT/"02_分析/中间结果/质量规则清单.csv")
    assert len(rules)>=8
    assert set(rules["质量维度"])=={"完整性","唯一性","有效性","一致性","参照完整性","及时性"}
    counts=rules.set_index("规则编号")["命中记录数"]
    assert counts["R01"]==500
    assert counts["R08"]==395
    assert counts["R14"]==15
    assert counts["R15"]==10
    assert counts["R16"]==898
    assert counts["R22"]==0
    recon=pd.read_csv(ROOT/"06_过程/对账表/人工与机器对账.csv")
    assert (recon["命中行数差"]==0).all()
    dictionary=pd.read_csv(ROOT/"02_分析/数据字典.csv")
    assert len(dictionary)==39
    sample=pd.read_csv(ROOT/"06_过程/手算稿/人工基准_40行_待本人核验.csv")
    assert len(sample)==40
    assert sample["CSV行号"].is_unique

if __name__=="__main__":
    test_outputs()
    print("ALL TESTS PASSED")
