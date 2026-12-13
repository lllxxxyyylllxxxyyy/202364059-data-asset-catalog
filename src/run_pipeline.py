# -*- coding: utf-8 -*-
"""题目A离线巡检流水线。作者：刘鑫宇，学号：202364059。
运行：python src/run_pipeline.py
原始数据只读；所有结果写入交付目录。"""
from __future__ import annotations
import json, re, shutil, sys
from pathlib import Path
from datetime import datetime
import numpy as np
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "01_数据" / "原始数据"
OUT = ROOT / "02_分析" / "中间结果"
CLEAN = ROOT / "01_数据" / "清洗后数据"
CHARTS = ROOT / "02_分析" / "图表"
APP = ROOT / "03_应用"
PROCESS = ROOT / "06_过程"
for p in [OUT, CLEAN, CHARTS, APP, PROCESS, PROCESS/"手算稿", PROCESS/"对账表"]:
    p.mkdir(parents=True, exist_ok=True)
BASE_DATE = pd.Timestamp("2026-12-01")
SEED = 20261015
plt.rcParams["font.sans-serif"] = ["Microsoft YaHei", "SimHei", "Arial Unicode MS"]
plt.rcParams["axes.unicode_minus"] = False

RULES = [
 ("R01","唯一性","orders","order_id+line_no","复合主键重复（整行相同）"),
 ("R02","完整性","orders","customer_id","客户编号为空"),
 ("R03","参照完整性","orders","product_id","商品编号无法关联商品主表"),
 ("R04","参照完整性","orders","customer_id","非空客户编号无法关联客户主表"),
 ("R05","有效性","orders","order_date","订单日期非ISO标准格式（含无法解析）"),
 ("R06","及时性","orders","order_date","订单日期晚于巡检基准日"),
 ("R07","及时性","orders","created_at","记录创建时间早于订单日期"),
 ("R08","一致性","orders","pay_amount","实付金额勾稽差异超过0.01元"),
 ("R09","有效性","orders","discount_rate","折扣率不在0至1之间"),
 ("R10","有效性","orders","pay_amount","实付金额为负"),
 ("R11","完整性","orders","cost_amount","成本金额为空"),
 ("R12","有效性","orders","channel","渠道去空格后不在六个已知取值内"),
 ("R13","一致性","orders","store_id","线上渠道带门店或线下渠道缺门店"),
 ("R22","一致性","orders","channel","渠道命名不规范（OFFLINE或首尾空格）"),
 ("R14","参照完整性","refunds","order_id+line_no","退款单无法关联订单行"),
 ("R15","一致性","refunds","refund_amount","退款金额超过订单行实付金额"),
 ("R16","完整性","customers_v2","prefer_channel","偏好渠道为空"),
 ("R17","有效性","customers_v2","prefer_channel","偏好渠道不在四个枚举值内"),
 ("R18","及时性","refunds","refund_date","退款日期晚于巡检基准日"),
 ("R19","及时性","products","updated_at","商品更新时间晚于巡检基准日"),
 ("R20","有效性","customers","phone","非空手机号不是11位数字"),
 ("R21","有效性","customers","email","非空邮箱缺少@"),
]
DIM_WEIGHTS = {"完整性":0.25,"唯一性":0.20,"有效性":0.20,"一致性":0.15,"参照完整性":0.10,"及时性":0.10}


def parse_date(series: pd.Series) -> pd.Series:
    s = series.astype("string").str.strip()
    s = s.str.replace(r"年|月", "-", regex=True).str.replace(r"日", "", regex=True)
    s = s.str.replace(r"[/.]", "-", regex=True)
    # D/M/YYYY and D.M.YYYY are day-first; ISO uses hyphens and is left unchanged.
    original = series.astype("string").str.strip()
    def one(v, raw):
        if pd.isna(v): return pd.NaT
        m0 = re.fullmatch(r"(\d{1,2})[/.](\d{1,2})[/.](\d{4})", str(raw))
        if m0:
            try: return pd.Timestamp(year=int(m0.group(3)), month=int(m0.group(2)), day=int(m0.group(1)))
            except: return pd.NaT
        m = re.fullmatch(r"(\d{1,2})-(\d{1,2})-(\d{4})", str(v))
        if m and int(m.group(1)) > 12:
            return pd.Timestamp(year=int(m.group(3)), month=int(m.group(2)), day=int(m.group(1)))
        try: return pd.Timestamp(v)
        except: return pd.NaT
    return pd.to_datetime([one(v, raw) for v, raw in zip(s, original)], errors="coerce")


def read_data():
    data = {n: pd.read_csv(SOURCE/f"{n}.csv", dtype=str, keep_default_na=False, encoding="utf-8-sig") for n in ["customers","products","orders","customers_v2","refunds","channel_map"]}
    for name, df in data.items():
        df.insert(0, "csv_row", np.arange(2, len(df)+2))
    return data


def enrich(d):
    o=d["orders"].copy()
    for c in ["line_no","quantity"]: o[c]=pd.to_numeric(o[c],errors="coerce")
    for c in ["unit_price","discount_rate","pay_amount","cost_amount"]: o[c]=pd.to_numeric(o[c],errors="coerce")
    o["order_date_parsed"]=parse_date(o["order_date"])
    o["created_at_parsed"]=pd.to_datetime(o["created_at"],errors="coerce")
    o["expected_pay"]=(o["quantity"]*o["unit_price"]*(1-o["discount_rate"])).round(2)
    o["pay_diff"]=(o["pay_amount"]-o["expected_pay"]).round(2)
    o["is_duplicate"]=o.duplicated(subset=["order_id","line_no"],keep=False)
    d["orders_enriched"]=o
    p=d["products"].copy(); p["updated_at_parsed"]=parse_date(p["updated_at"]); d["products_enriched"]=p
    c=d["customers_v2"].copy(); d["customers_v2_enriched"]=c
    r=d["refunds"].copy(); r["line_no"]=pd.to_numeric(r["line_no"],errors="coerce"); r["refund_amount"]=pd.to_numeric(r["refund_amount"],errors="coerce"); r["refund_date_parsed"]=parse_date(r["refund_date"]); d["refunds_enriched"]=r


def run_rules(d):
    o=d["orders_enriched"]; p=d["products_enriched"]; c=d["customers_v2_enriched"]; r=d["refunds_enriched"]
    pids=set(d["products"]["product_id"]); cids=set(d["customers"]["customer_id"])
    order_amount=o.groupby(["order_id","line_no"],dropna=False)["pay_amount"].max().to_dict()
    masks={
      "R01":o["is_duplicate"], "R02":o["customer_id"].eq(""),
      "R03":~o["product_id"].isin(pids), "R04":o["customer_id"].ne("") & ~o["customer_id"].isin(cids),
      "R05":~o["order_date"].str.fullmatch(r"\d{4}-\d{2}-\d{2}"), "R06":o["order_date_parsed"].gt(BASE_DATE),
      "R07":o["created_at_parsed"].lt(o["order_date_parsed"]), "R08":o["pay_diff"].abs().gt(0.01),
      "R09":~o["discount_rate"].between(0,1), "R10":o["pay_amount"].lt(0), "R11":o["cost_amount"].isna() | o["cost_amount"].eq(""),
      "R12":~o["channel"].str.strip().isin(["线上","线下","小程序","电商","线上商城","OFFLINE","第三方电商","线下门店"]),
      "R13":(o["channel"].str.strip().isin(["线上","电商","线上商城","小程序","第三方电商"]) & o["store_id"].ne("")) | (o["channel"].str.strip().isin(["线下","OFFLINE","线下门店"]) & o["store_id"].eq("")),
      "R22":o["channel"].str.strip().isin(["OFFLINE"]) | o["channel"].ne(o["channel"].str.strip()),
      "R14":~r.set_index(["order_id","line_no"]).index.isin(o.set_index(["order_id","line_no"]).index),
      "R15":[ (amt-order_amount.get((oid,line),np.nan)) > 0.01 if (oid,line) in order_amount else False for amt,oid,line in zip(r["refund_amount"],r["order_id"],r["line_no"])],
      "R16":c["prefer_channel"].eq(""), "R17":c["prefer_channel"].ne("") & ~c["prefer_channel"].isin(["线下","线上","小程序","电商"]),
      "R18":r["refund_date_parsed"].gt(BASE_DATE), "R19":p["updated_at_parsed"].gt(BASE_DATE),
      "R20":d["customers"]["phone"].ne("") & ~d["customers"]["phone"].str.fullmatch(r"\d{11}"),
      "R21":d["customers"]["email"].ne("") & ~d["customers"]["email"].str.contains("@",regex=False),
    }
    frame={"R01":o,"R02":o,"R03":o,"R04":o,"R05":o,"R06":o,"R07":o,"R08":o,"R09":o,"R10":o,"R11":o,"R12":o,"R13":o,"R22":o,
           "R14":r,"R15":r,"R16":c,"R17":c,"R18":r,"R19":p,"R20":d["customers"],"R21":d["customers"]}
    rows=[]; summary=[]
    for rid,dim,table,field,desc in RULES:
        sub=frame[rid].loc[masks[rid]].copy()
        summary.append({"规则编号":rid,"质量维度":dim,"表名":table,"字段":field,"规则描述":desc,"命中记录数":len(sub),"检查记录数":len(frame[rid]),"命中率":len(sub)/len(frame[rid])})
        for _,x in sub.iterrows():
            key=x.get("order_id",x.get("customer_id",x.get("product_id",x.get("refund_id",""))))
            line=x.get("line_no","")
            evidence="; ".join(f"{k}={x.get(k,'')}" for k in [field,"order_date","created_at","pay_amount","expected_pay","pay_diff","discount_rate","product_id","customer_id","channel","store_id","prefer_channel","refund_amount","phone","email","updated_at"] if k in x.index)
            rows.append({"问题编号":f"{rid}-{int(x['csv_row']):05d}","规则编号":rid,"质量维度":dim,"表名":table,"字段名":field,"定位（主键或行号）":f"CSV行{int(x['csv_row'])}; {key}"+(f"|{line}" if line!="" else ""),"问题类型":desc,"严重级别":"高" if rid in ["R01","R03","R04","R08","R14","R15"] else "中","证据（原值/统计）":evidence,"影响说明":"影响报表准确性或可追溯性","修复建议":"按规则修正源系统并重跑","状态":"待整改"})
    issues=pd.DataFrame(rows)
    return pd.DataFrame(summary),issues


def scores(summary,issues):
    dims=[]
    for dim,w in DIM_WEIGHTS.items():
        s=summary[summary["质量维度"]==dim]
        # Mean of per-rule scores; equal rule weight avoids large tables dominating.
        sc=float((100*(1-s["命中率"])).mean())
        dims.append({"质量维度":dim,"权重":w,"维度得分":round(sc,2),"问题记录数":int(s["命中记录数"].sum())})
    dimdf=pd.DataFrame(dims); dimdf["加权贡献"]=dimdf["质量维度"].map(DIM_WEIGHTS)*dimdf["维度得分"]
    overall=round(dimdf["加权贡献"].sum(),2)
    sens=[]
    for dim in DIM_WEIGHTS:
        for delta in [-0.1,0.1]:
            w={k:DIM_WEIGHTS[k] for k in DIM_WEIGHTS}; w[dim]+=delta
            other=1-w[dim]; scale=other/(1-DIM_WEIGHTS[dim])
            for k in w:
                if k!=dim: w[k]*=scale
            score=sum(dimdf.set_index("质量维度").loc[k,"维度得分"]*w[k] for k in w)
            sens.append({"调整维度":dim,"调整幅度":delta,"新权重":round(w[dim],2),"调整后总分":round(score,2),"相对基准变化":round(score-overall,2)})
    return overall,dimdf,pd.DataFrame(sens)


def score_by_table(summary):
    rows=[]
    for table in ["customers","products","orders","customers_v2","refunds"]:
        s=summary[summary["表名"]==table]
        total=0.0; weight_sum=0.0
        for dim,w in DIM_WEIGHTS.items():
            sd=s[s["质量维度"]==dim]
            if len(sd):
                total += w*float((100*(1-sd["命中率"])).mean()); weight_sum += w
        rows.append({"表名":table,"记录数":int(s["检查记录数"].max()) if len(s) else 0,"规则数":len(s),"问题记录数":int(s["命中记录数"].sum()),"表质量分":round(total/weight_sum,2) if weight_sum else 100.0})
    return pd.DataFrame(rows)


def ledger(d):
    o=d["orders_enriched"]; sample=o.sample(n=40,random_state=SEED).copy()
    pids=set(d["products"]["product_id"]); cids=set(d["customers"]["customer_id"])
    sample["空值"]=sample[["order_id","line_no","order_date","product_id","quantity","unit_price","discount_rate","pay_amount","channel","order_status","created_at"]].eq("").any(axis=1) | sample["cost_amount"].isna() | sample["cost_amount"].eq("")
    sample["重复"]=sample["is_duplicate"]
    sample["孤儿外键"]=(~sample["product_id"].isin(pids)) | (sample["customer_id"].ne("") & ~sample["customer_id"].isin(cids))
    sample["格式不一致"]=~sample["order_date"].str.fullmatch(r"\d{4}-\d{2}-\d{2}") | sample["channel"].eq("OFFLINE") | sample["channel"].ne(sample["channel"].str.strip())
    sample["金额异常"]=sample["pay_diff"].abs().gt(0.01) | ~sample["discount_rate"].between(0,1) | sample["pay_amount"].lt(0) | (sample["pay_amount"].eq(0)&sample["quantity"].gt(0))
    sample["时间倒挂"]=sample["created_at_parsed"].lt(sample["order_date_parsed"]) | sample["order_date_parsed"].gt(BASE_DATE)
    cols=["csv_row","order_id","line_no","product_id","customer_id","order_date","created_at","quantity","unit_price","discount_rate","pay_amount","expected_pay","pay_diff","cost_amount","channel","store_id","空值","重复","孤儿外键","格式不一致","金额异常","时间倒挂"]
    return sample[cols].rename(columns={"csv_row":"CSV行号"})


def dictionary(d):
    meanings={
    "product_id":("商品唯一编号","P0001","商品中心","商品主键，不得为空且唯一"),
    "product_name":("商品名称","静音落地扇","商品中心","展示用名称，不得为空"),
    "category":("商品品类","家用电器等17种原始写法","商品中心","未标准化，需建立品类主数据"),
    "unit_price":("商品标准售价","299.00元","商品中心","非负金额"),
    "cost_price":("商品标准成本价","168.50元","商品中心","非负金额"),
    "status":("商品状态","在售/停售/缺货","商品中心","三值枚举"),
    "created_at":("商品创建日期","2023-05-12","商品中心","YYYY-MM-DD"),
    "updated_at":("商品最近更新日期","2024-03-08","商品中心","YYYY-MM-DD，不早于创建日"),
    "customer_id":("客户唯一编号","C00001","CRM","客户主键，不得为空且唯一"),
    "customer_name":("客户虚构姓名","王伟","CRM","不得为空"),
    "gender":("客户性别","男/女/未知","CRM","三值枚举"),
    "phone":("客户手机号","13800138000","CRM","可空；非空时应为11位数字"),
    "email":("客户邮箱","user1@example.com","CRM","可空；非空时应含@"),
    "city":("客户所在城市","杭州等10城","CRM","可空"),
    "register_date":("客户注册日期","2024/3/5","CRM","文本多格式，需标准化"),
    "member_level":("会员等级","普通/银卡/金卡/铂金","CRM","四值枚举"),
    "birthday":("客户生日","1990年5月1日","CRM","文本多格式，需标准化"),
    "order_id":("订单号","O202500001","交易系统","与line_no组成复合主键"),
    "line_no":("订单行号","1","交易系统","与order_id组成复合主键"),
    "order_date":("下单日期","2025-06-18","交易系统","文本多格式，需标准化"),
    "product_id":("订单关联商品编号","P0001","交易系统","应参照products.product_id"),
    "customer_id":("订单关联客户编号","C00001","交易系统","可空；非空应参照customers.customer_id"),
    "quantity":("购买数量","2件","交易系统","正整数"),
    "unit_price":("订单成交单价","299.00元","交易系统","非负金额；不等同标准售价"),
    "discount_rate":("折扣率","0.10","交易系统","0至1；0.10表示九折"),
    "pay_amount":("订单行实付金额","538.20元","交易系统","应勾稽quantity×unit_price×(1-discount_rate)"),
    "cost_amount":("订单行成本金额","337.00元","交易系统","可空；不应大于实付金额"),
    "channel":("销售渠道","线上/线下/小程序/电商/线上商城/OFFLINE","交易系统","六个原始值，v2按映射表归并"),
    "store_id":("门店编号","S01","交易系统","线下必填，线上可空"),
    "order_status":("订单状态","已完成/已退款/已取消/待支付","交易系统","四值枚举"),
    "created_at":("记录创建时间","2025-06-18 14:22:31","交易系统","应不早于order_date"),
    }
    types={"products":"文本","customers":"文本","orders":"文本"}
    rows=[]
    for table,df in d.items():
        if table.endswith("_enriched"): continue
        if table not in ["products","customers","orders","customers_v2","refunds"]: continue
        base="customers" if table=="customers_v2" else table
        for col in [c for c in df.columns if c!="csv_row"]:
            if table=="customers_v2" and col not in ["is_blacklist","prefer_channel"]:
                continue
            if table=="customers_v2" and col in ["is_blacklist","prefer_channel"]:
                m=("是否黑名单","是/否","CRM","二值枚举") if col=="is_blacklist" else ("偏好销售渠道","线下/线上/小程序/电商","CRM","四值枚举，可空但需整改")
            elif table=="refunds":
                m={"refund_id":("退款流水号","RF00001","交易系统","主键，唯一"),"order_id":("原订单号","O202500001","交易系统","与line_no联合参照订单"),"line_no":("原订单行号","1","交易系统","与order_id联合参照订单"),"refund_date":("退款日期","2026-01-01","交易系统","ISO日期"),"refund_amount":("退款金额","100.00元","交易系统","不得超过订单行实付"),"refund_reason":("退款原因","七天无理由/质量问题/发错货/其他","交易系统","四值枚举")}[col]
            else: m=meanings.get(col,(col,"待确认","待确认","待确认"))
            dtype="整数" if col in ["line_no","quantity"] else "数值" if col in ["unit_price","cost_price","discount_rate","pay_amount","cost_amount","refund_amount"] else "日期时间" if col=="created_at" else "日期" if col in ["refund_date","updated_at"] else "文本"
            rows.append({"表名":table,"字段名":col,"业务含义":m[0],"数据类型":dtype,"是否必填":"是" if col not in ["customer_id","cost_amount","store_id","phone","email","city","gender","member_level","birthday","prefer_channel"] else "否","取值范围或约束":m[3],"来源系统":m[2],"责任人":"待确认","更新频率":"每日导出" if table in ["orders","refunds"] else "按变更导出","敏感级别":"内部" if col not in ["phone","email","customer_name"] else "敏感（脱敏）","判断依据":f"字段清单+样本值；示例：{m[1]}","版本":"v1" if table not in ["customers_v2","refunds"] else "v2"})
    return pd.DataFrame(rows)


def charts(overall,dimdf,summary,table_stats):
    fig,ax=plt.subplots(figsize=(10,6))
    ax.bar(dimdf["质量维度"],dimdf["维度得分"],color="#5470C6")
    ax.set_ylim(0,100); ax.set_ylabel("维度得分（0—100分）"); ax.set_title("图1 按质量维度的得分对比（基准日2026-12-01）")
    for i,v in enumerate(dimdf["维度得分"]): ax.text(i,v+1,f"{v:.2f}",ha="center")
    ax.grid(axis="y",alpha=.25); fig.tight_layout(); fig.savefig(CHARTS/"图1_质量维度得分.png",dpi=180); plt.close(fig)
    fig,ax=plt.subplots(figsize=(10,6))
    x=np.arange(len(table_stats)); w=.36
    ax.bar(x-w/2,table_stats["记录数"],w,label="记录数（行）")
    ax.bar(x+w/2,table_stats["问题记录数"],w,label="问题记录数（条）",color="#E67E22")
    ax.set_xticks(x,table_stats["表名"]); ax.set_ylabel("数量（行/条）"); ax.set_title("图2 各表记录数与问题数对比（问题按规则命中计）"); ax.legend(); ax.grid(axis="y",alpha=.25)
    fig.tight_layout(); fig.savefig(CHARTS/"图2_表记录数与问题数.png",dpi=180); plt.close(fig)


def build_app(summary,issues,dimdf,table_stats,overall,dictdf,meta):
    payload={"overall":overall,"dimensions":dimdf.to_dict("records"),"tables":table_stats.to_dict("records"),"rules":summary.to_dict("records"),"issues":issues.head(1000).fillna("").to_dict("records"),"dictionary":dictdf.fillna("").to_dict("records"),"meta":meta}
    data=json.dumps(payload,ensure_ascii=False,default=str)
    html='''<!doctype html><html lang="zh-CN"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>企业数据资产目录与质量巡检</title><style>
body{font-family:"Microsoft YaHei",system-ui,sans-serif;margin:0;background:#f4f6fa;color:#172033}header{background:#172033;color:#fff;padding:28px 36px}header h1{margin:0 0 8px}main{max-width:1200px;margin:24px auto;padding:0 20px}.cards{display:grid;grid-template-columns:repeat(4,1fr);gap:16px}.card,section{background:#fff;border-radius:14px;padding:20px;box-shadow:0 4px 18px #1720330d}.big{font-size:32px;font-weight:700;color:#5470c6}section{margin-top:20px}input,select{padding:10px;border:1px solid #ccd3df;border-radius:8px;margin-right:8px}table{width:100%;border-collapse:collapse;font-size:13px}th,td{padding:9px;border-bottom:1px solid #e7eaf0;text-align:left;vertical-align:top}th{background:#eef2f8;position:sticky;top:0}.scroll{max-height:520px;overflow:auto}.tag{display:inline-block;background:#e8edfb;color:#3b55a5;padding:3px 8px;border-radius:20px}.muted{color:#687386;font-size:13px}footer{padding:30px;text-align:center;color:#687386}@media(max-width:800px){.cards{grid-template-columns:1fr 1fr}}
</style></head><body><header><h1>企业数据资产目录与质量巡检助手</h1><div>题目A · 刘鑫宇 · 202364059 · 离线版 v2 · 基准日 2026-12-01</div></header><main>
<div class="cards"><div class="card"><div class="muted">总体质量分</div><div class="big" id="score"></div></div><div class="card"><div class="muted">纳入巡检表</div><div class="big">5</div></div><div class="card"><div class="muted">质量规则</div><div class="big" id="rulecount"></div></div><div class="card"><div class="muted">问题记录</div><div class="big" id="issuecount"></div></div></div>
<section><h2>质量维度</h2><div class="scroll"><table><thead><tr><th>维度</th><th>权重</th><th>得分</th><th>问题记录数</th></tr></thead><tbody id="dims"></tbody></table></div></section>
<section><h2>规则与问题明细</h2><input id="q" placeholder="搜索规则、表、字段或主键"><select id="dim"><option value="">全部维度</option></select><div class="scroll"><table><thead><tr><th>规则</th><th>维度</th><th>表</th><th>字段</th><th>描述</th><th>命中</th></tr></thead><tbody id="rules"></tbody></table></div><h3>问题明细（展示前1000条，完整见CSV）</h3><div class="scroll"><table><thead><tr><th>编号</th><th>表</th><th>字段</th><th>定位</th><th>证据</th></tr></thead><tbody id="issues"></tbody></table></div></section>
<section><h2>数据字典</h2><input id="dq" placeholder="搜索表名、字段名或业务含义"><div class="scroll"><table><thead><tr><th>表</th><th>字段</th><th>业务含义</th><th>约束</th><th>来源</th><th>版本</th></tr></thead><tbody id="dict"></tbody></table></div></section>
</main><footer>数据为课程模拟脱敏数据，仅用于教学。原始文件未修改。</footer><script>const D=DATA;
document.getElementById('score').textContent=D.overall.toFixed(2);document.getElementById('rulecount').textContent=D.rules.length;document.getElementById('issuecount').textContent=D.rules.reduce((a,b)=>a+b['命中记录数'],0);
const dimSel=document.getElementById('dim');[...new Set(D.rules.map(x=>x['质量维度']))].forEach(x=>{let o=document.createElement('option');o.value=x;o.textContent=x;dimSel.appendChild(o)});
const esc=s=>String(s??'').replace(/[&<>]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;'}[c]));
function drawRules(){let q=document.getElementById('q').value.toLowerCase(),dim=dimSel.value;document.getElementById('rules').innerHTML=D.rules.filter(x=>(!dim||x['质量维度']===dim)&&JSON.stringify(x).toLowerCase().includes(q)).map(x=>`<tr><td><span class="tag">${esc(x['规则编号'])}</span></td><td>${esc(x['质量维度'])}</td><td>${esc(x['表名'])}</td><td>${esc(x['字段'])}</td><td>${esc(x['规则描述'])}</td><td>${x['命中记录数']}</td></tr>`).join('');let q2=q;document.getElementById('issues').innerHTML=D.issues.filter(x=>JSON.stringify(x).toLowerCase().includes(q2)).slice(0,200).map(x=>`<tr><td>${esc(x['问题编号'])}</td><td>${esc(x['表名'])}</td><td>${esc(x['字段名'])}</td><td>${esc(x['定位（主键或行号）'])}</td><td>${esc(x['证据（原值/统计）'])}</td></tr>`).join('')}
document.getElementById('q').oninput=drawRules;dimSel.onchange=drawRules;
document.getElementById('dims').innerHTML=D.dimensions.map(x=>`<tr><td>${esc(x['质量维度'])}</td><td>${(x['权重']*100).toFixed(0)}%</td><td>${x['维度得分'].toFixed(2)}</td><td>${x['问题记录数']}</td></tr>`).join('');
function drawDict(){let q=document.getElementById('dq').value.toLowerCase();document.getElementById('dict').innerHTML=D.dictionary.filter(x=>JSON.stringify(x).toLowerCase().includes(q)).map(x=>`<tr><td>${esc(x['表名'])}</td><td>${esc(x['字段名'])}</td><td>${esc(x['业务含义'])}</td><td>${esc(x['取值范围或约束'])}</td><td>${esc(x['来源系统'])}</td><td>${esc(x['版本'])}</td></tr>`).join('')}document.getElementById('dq').oninput=drawDict;drawDict();drawRules();
</script></body></html>'''.replace("DATA",data)
    (APP/"index.html").write_text(html,encoding="utf-8")


def main():
    d=read_data(); enrich(d)
    summary_v1,issues_v1=run_rules(d)
    v1_overall,v1_dimdf,_=scores(summary_v1[summary_v1["表名"].isin(["customers","products","orders"])], issues_v1[issues_v1["表名"].isin(["customers","products","orders"])])
    d2=dict(d)
    o2=d["orders_enriched"].copy()
    o2["channel"]=o2["channel"].str.strip().map({"线上":"线上商城","线上商城":"线上商城","电商":"第三方电商","小程序":"小程序","线下":"线下门店","OFFLINE":"线下门店"})
    d2["orders_enriched"]=o2
    summary,issues=run_rules(d2); overall,dimdf,sensitivity=scores(summary,issues)
    table_scores=score_by_table(summary)
    sample=ledger(d); dictdf=dictionary(d)
    table_stats=issues.groupby("表名").size().rename("问题记录数").reset_index()
    counts={"customers":len(d["customers"]),"products":len(d["products"]),"orders":len(d["orders"]),"customers_v2":len(d["customers_v2"]),"refunds":len(d["refunds"])}
    table_stats["记录数"]=table_stats["表名"].map(counts)
    charts(overall,dimdf,summary,table_stats)
    summary_v1.to_csv(OUT/"质量规则清单_v1.csv",index=False,encoding="utf-8-sig")
    issues_v1.to_csv(OUT/"质量问题记录_v1.csv",index=False,encoding="utf-8-sig")
    summary.to_csv(OUT/"质量规则清单.csv",index=False,encoding="utf-8-sig")
    issues.to_csv(OUT/"质量问题记录.csv",index=False,encoding="utf-8-sig")
    dimdf.to_csv(OUT/"质量维度得分.csv",index=False,encoding="utf-8-sig")
    sensitivity.to_csv(OUT/"权重敏感性分析.csv",index=False,encoding="utf-8-sig")
    table_scores.to_csv(OUT/"分表质量分.csv",index=False,encoding="utf-8-sig")
    score_by_table(summary_v1).to_csv(OUT/"分表质量分_v1.csv",index=False,encoding="utf-8-sig")
    v1_dimdf.to_csv(OUT/"质量维度得分_v1.csv",index=False,encoding="utf-8-sig")
    pd.DataFrame([{"版本":"v1","总体质量分":v1_overall},{"版本":"v2","总体质量分":overall}]).to_csv(PROCESS/"对账表"/"版本质量分对比.csv",index=False,encoding="utf-8-sig")
    sample.to_csv(PROCESS/"手算稿"/"人工基准_40行_待本人核验.csv",index=False,encoding="utf-8-sig")
    dictdf.to_csv(ROOT/"02_分析"/"数据字典.csv",index=False,encoding="utf-8-sig")
    # 清洗结果：不覆盖原表，保留定位列并增加标准日期与映射渠道。
    clean=d["orders_enriched"].copy(); clean["channel_standard"]=clean["channel"].str.strip().map({"线上":"线上商城","线上商城":"线上商城","电商":"第三方电商","小程序":"小程序","线下":"线下门店","OFFLINE":"线下门店"})
    clean.to_csv(CLEAN/"orders_clean.csv",index=False,encoding="utf-8-sig")
    for n in ["customers_v2","refunds"]: d[n].to_csv(CLEAN/f"{n}_clean.csv",index=False,encoding="utf-8-sig")
    # 三方对账：人工样本与机器规则在同一40行上的计数。
    recon=[]
    mapping={"空值":["R02","R11"],"重复":["R01"],"孤儿外键":["R03","R04"],"格式不一致":["R05","R22"],"金额异常":["R08","R09","R10"],"时间倒挂":["R06","R07"]}
    machine=issues_v1[issues_v1["规则编号"].isin(sum(mapping.values(),[]))]
    for cat,rids in mapping.items():
        h=int(sample[cat].sum()); m=int(machine[machine["规则编号"].isin(rids)]["定位（主键或行号）"].str.extract(r"CSV行(\d+)")[0].astype(int).isin(sample["CSV行号"]).sum())
        recon.append({"问题类别":cat,"人工样本命中行数":h,"机器规则命中行数":m,"命中行数差":m-h,"说明":"人工列为AI预标注待本人逐行核验；机器列按规则命中去重"})
    pd.DataFrame(recon).to_csv(PROCESS/"对账表"/"人工与机器对账.csv",index=False,encoding="utf-8-sig")
    # 变更对比：同一规则在v1/v2的差异由映射与新增表产生。
    v1=summary_v1[summary_v1["表名"].isin(["customers","products","orders"])][["规则编号","质量维度","表名","命中记录数"]].copy()
    v1.columns=["规则编号","质量维度","表名","v1命中数"]
    v2=summary[["规则编号","命中记录数"]].rename(columns={"命中记录数":"v2命中数"})
    diff=v1.merge(v2,on="规则编号",how="outer"); diff["变化量"]=diff["v2命中数"].fillna(0)-diff["v1命中数"].fillna(0)
    diff.to_csv(PROCESS/"对账表"/"v1_v2规则差异.csv",index=False,encoding="utf-8-sig")
    meta={"生成时间":datetime.now().isoformat(timespec="seconds"),"随机种子":SEED,"基准日":str(BASE_DATE.date()),"抽样命令":"orders.sample(n=40, random_state=20261015)","规则数":len(summary),"问题记录数":len(issues),"v1质量分":v1_overall,"v2质量分":overall,"分表质量分":table_scores.to_dict("records")}
    build_app(summary,issues,dimdf,table_stats,overall,dictdf,meta)
    print(json.dumps({"总体质量分":overall,"问题记录数":len(issues),"规则数":len(summary),"样本行数":len(sample),"表统计":table_stats.to_dict("records")},ensure_ascii=False,indent=2))

if __name__=="__main__": main()
