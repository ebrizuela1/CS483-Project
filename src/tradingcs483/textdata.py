"""News snapshots and SEC report text; availability is conservatively first retrieval."""
import hashlib
import json
import os
import re
import time
from pathlib import Path
from urllib.parse import urlparse
from .storage import save_json, utcnow
from .providers import http_session, get_json


def text_features(text):
    words = re.findall(r'[a-z]+', text.lower())
    positive = {'growth', 'profit', 'profits', 'improved', 'increase', 'strong', 'exceeded'}
    negative = {'loss', 'losses', 'decline', 'risk', 'weak', 'decreased', 'litigation'}
    return {'word_count': len(words), 'tone': (sum(w in positive for w in words)-sum(w in negative for w in words))/max(len(words),1)}


def store_document(cfg, symbol, kind, source_id, published_at, title, text, url, raw):
    now = utcnow()
    digest = hashlib.sha256(text.encode()).hexdigest()
    key = hashlib.sha256(f'{symbol}|{kind}|{source_id}|{digest}'.encode()).hexdigest()
    path = Path(cfg['root'])/'bronze'/'text'/f'{key}.json'
    if path.exists():
        return False  # Preserve first availability; revised content gets a new record.
    save_json(path, dict(symbol=symbol, kind=kind, source_id=source_id, published_at=str(published_at or ''),
        available_at=now, retrieved_at=now, title=title, text=text, url=url, content_sha256=digest,
        **text_features(text), raw=raw))
    return True


def collect_news(cfg):
    import yfinance as yf
    results=[]
    for symbol in cfg['symbols']:
        try:
            ticker=yf.Ticker(symbol)
            count=0
            for tab in ['news','press releases']:
                articles=ticker.get_news(count=cfg['news_count'],tab=tab)
                for item in articles:
                    c=item.get('content') or {}
                    title=c.get('title') or ''
                    summary=c.get('summary') or c.get('description') or ''
                    url=(c.get('canonicalUrl') or c.get('clickThroughUrl') or {}).get('url','')
                    count += store_document(cfg,symbol,'news',item.get('id') or url,c.get('pubDate'),title,
                                            title+'\n'+summary,url,item)
            results.append(dict(symbol=symbol,new_documents=count,status='ok' if count else 'empty_or_cached'))
        except Exception as exc:
            results.append(dict(symbol=symbol,status='error',error=str(exc)))
    save_json(Path(cfg['root'])/'reports'/'news_collection.json',results)
    return results


def collect_filings(cfg):
    from bs4 import BeautifulSoup
    agent=os.environ.get('SEC_USER_AGENT','')
    if '@' not in agent:
        raise ValueError('Set SEC_USER_AGENT to your project and actual contact email.')
    client=http_session({'User-Agent':agent})
    def fetch(url, json_response=True):
        time.sleep(.3)
        if json_response: return get_json(client,url)
        response=client.get(url,timeout=(15,120)); response.raise_for_status(); return response.text
    mapping=fetch('https://www.sec.gov/files/company_tickers.json')
    mapping={r['ticker']:r for r in mapping.values()}
    results=[]
    for symbol in cfg['symbols']:
        try:
            entry=mapping.get(symbol.replace('.','-'))
            if not entry:
                results.append(dict(symbol=symbol,status='no_cik')); continue
            cik=int(entry['cik_str'])
            submissions=fetch(f'https://data.sec.gov/submissions/CIK{cik:010d}.json')
            recent=submissions['filings']['recent']; count=0; selected=0
            for i,form in enumerate(recent['form']):
                if form not in ['10-K','10-Q','8-K']: continue
                if selected >= cfg['filing_limit']: break
                selected+=1
                accession=recent['accessionNumber'][i]
                document=recent['primaryDocument'][i]
                url=f'https://www.sec.gov/Archives/edgar/data/{cik}/{accession.replace("-", "")}/{document}'
                html=fetch(url,False)
                soup=BeautifulSoup(html,'html.parser')
                for node in soup(['script','style']): node.decompose()
                text=soup.get_text(' ',strip=True)
                count+=store_document(cfg,symbol,'filing',accession,recent['acceptanceDateTime'][i],
                    form+' '+recent['filingDate'][i],text,url,{'form':form,'accession':accession})
            results.append(dict(symbol=symbol,status='ok',new_documents=count))
        except Exception as exc:
            results.append(dict(symbol=symbol,status='error',error=str(exc)))
    save_json(Path(cfg['root'])/'reports'/'filing_collection.json',results)
    return results


TEXT_FEATURES=['text_count','news_count_7d','filing_count_7d','text_tone','text_words']


def join_text(frame,cfg):
    from pyspark.sql import functions as F
    path=Path(cfg['root'])/'bronze'/'text'
    if not list(path.glob('*.json')):
        raise ValueError('No text collected. Run news and filings first, or set use_text: false.')
    docs=(frame.sparkSession.read.option('multiLine',True).json(str(path))
          .select('symbol','kind','tone','word_count',F.to_timestamp('available_at').alias('available_at')))
    # Availability, not fiscal period or a backdated publication time, controls joins.
    f=frame.alias('f'); d=docs.alias('d')
    joined=f.join(d,(F.col('f.symbol')==F.col('d.symbol')) &
        (F.col('d.available_at')<=F.col('f.session_close')) &
        (F.col('d.available_at')>F.col('f.session_close')-F.expr('INTERVAL 7 DAYS')),'left')
    aggregated=joined.groupBy(F.col('f.symbol').alias('symbol'),F.col('f.date').alias('date')).agg(
        F.count('d.available_at').cast('double').alias('text_count'),
        F.sum(F.when(F.col('d.kind')=='news',1.0).otherwise(0.0)).alias('news_count_7d'),
        F.sum(F.when(F.col('d.kind')=='filing',1.0).otherwise(0.0)).alias('filing_count_7d'),
        F.coalesce(F.avg('d.tone'),F.lit(0.0)).alias('text_tone'),
        F.coalesce(F.sum('d.word_count'),F.lit(0.0)).cast('double').alias('text_words'))
    return frame.join(aggregated,['symbol','date'],'left')
