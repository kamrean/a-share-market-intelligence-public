"""Official Tier A sources (GET/POST, no PDF, no SEC), BLS macro, and Tier B fast news for V3 Stage 2."""

from __future__ import annotations

import argparse
from contextlib import closing
from datetime import datetime, timezone
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import re
import sqlite3
from typing import Any, Callable, Mapping, Sequence

from . import daily_live, multi_source_fetch as fetch, multi_source_news as news
from .models import Invalid, canonical, digest, instant, stamp, text, utc_now
from .store import external_path
from .v2_collect_daily import sanitize_news_wire_prefix
from .v2_contracts import V2Taxonomy, load_v2_taxonomy
from .v2_event_ingest import (
    DEFAULT_SOURCE_TIMEZONES,
    NormalizedEventCandidate,
    extract_event_timing,
    resolve_impact_sectors,
)
from .v2_source_adapters import (
    NEW_NEWS_SOURCES,
    build_endpoint_request,
    parse_eastmoney_fast_news,
    parse_sina_7x24_finance,
    parse_wallstreetcn_lives,
)
from .v3_event_store import (
    ALLOWED_DATE_PRECISIONS,
    ALLOWED_RECORD_KINDS,
    ALLOWED_TIER_A_OFFICIAL_SOURCES,
    FORBIDDEN_EVENT_SOURCES,
    V3EventStore,
    classify_cninfo_impact_level,
    extract_cninfo_entity_name,
    sanitize_cninfo_locator,
    strip_stock_codes_for_sector_aggregation,
)
from .v3_market_store import V3MarketStore
from .v3_transport import (
    assert_non_ci_network_allowed,
    default_v3_data_dir,
    dispatch_v3_request,
    external_v3_dir,
    fetch_with_retry,
    normalize_utc_key,
    parse_json_bytes_strict,
    sanitize_utf8_text,
)

# Strictly excluded per V3 blueprint: sec_edgar is forbidden; cninfo PDF scraping is forbidden.
OFFICIAL_EVENT_SOURCES = ("cninfo_disclosure", "fed_press", "hkex_news", "nvidia_ir", "bls_macro")
FAST_NEWS_SOURCES = ("sina_7x24_finance", "eastmoney_fast_news", "wallstreetcn_lives")

OFFICIAL_SOURCE_LICENSES = {
    "cninfo_disclosure": "cninfo_public_disclosure",
    "fed_press": "fed_public_official",
    "hkex_news": "hkex_public_official",
    "nvidia_ir": "nvidia_public_ir",
    "bls_macro": "bls_public_official",
}

BLS_SERIES_IDS = ("CUUR0000SA0", "CES0000000001")
_BLS_META = {
    "CUUR0000SA0": {"label_zh": "美国CPI-U通胀指数", "unit": "index_1982_84_100"},
    "CES0000000001": {"label_zh": "美国非农就业人数(千人)", "unit": "thousands_persons"},
}

_RUMOR_CUE_RE = re.compile(
    r"(?:传闻|市场消息|消息人士|据悉|网传|小作文|传言|可能|有望|预计|拟|或将|计划|拟定|据称|市场猜测|"
    r"\b(?:rumor|reportedly|sources?\s+say|expected\s+to|may|might|could|plans?\s+to|planning\s+to)\b)",
    re.IGNORECASE,
)
_OCCURRENCE_CUE_RE = re.compile(
    r"(?:公告|正式发布|批准|通过|落地|实施|生效|印发|公布|披露|已完成|已落地|召开|开幕|签署|签约|"
    r"\b(?:announced|announces|approved|approves|released|releases|enacted|enacts|effective|completed|"
    r"published|publishes|adopted|adopts|decided|decides|issued)\b)",
    re.IGNORECASE,
)
_TUPLE_PUBLICATION_CUE_RE = re.compile(
    r"(?:公告|正式发布|批准|通过|发布|公布|披露|"
    r"\b(?:announced|announces|approved|approves|released|releases|published|publishes|issued)\b)",
    re.IGNORECASE,
)
_ISSUES_WORD_RE = re.compile(r"\bissues\b", re.IGNORECASE)
_ISSUES_VALID_OBJ_RE = re.compile(
    r"^\s+(?:a|an|the|its|new|official|joint|final|updated|revised|quarterly|annual|monthly|policy|fomc|monetary|"
    r"statement|guidance|results|minutes|report|rule|order|directive|warning|financial|q[1-4]|first|second|third|fourth)\b",
    re.IGNORECASE,
)
_ISSUES_REL_VERB_RE = re.compile(
    r"\b(?:omits|omitted|raises|raised|faces|faced|ignores|ignored|highlights|highlighted|mentions|mentioned|"
    r"addresses|addressed|creates|created|leaves|left|poses|posed|avoids|avoided|lacks|lacked|reveals|revealed|"
    r"discusses|discussed|tracks|tracked|identifies|identified|notes|noted|remains|remained)\b",
    re.IGNORECASE,
)
_ISSUES_BAD_PREV_RE = re.compile(
    r"\b(?:reviews|review|raises|raise|addresses|address|discusses|discuss|highlights|highlight|"
    r"faces|face|resolves|resolve|notes|note|lists|list|covers|cover|tackles|tackle|ignores|ignore|"
    r"studies|study|examines|examine|identifies|identify|evaluates|evaluate|monitors|monitor|assesses|assess|"
    r"weighs|weigh|considers|consider|flags|flag|mentions|mention|avoids|avoid|cites|cite|to|on|with|for|of|in|"
    r"the|these|those|such|key|major|minor|other|several|many|some|few|certain|specific|legal|policy|economic|"
    r"financial|regulatory|banking|inflation|labor|structural|technical|operational|pending|remaining|unresolved|"
    r"ongoing|underlying|broader|wider|similar|related|fiscal|trade|supply|credit|debt|liquidity|governance)\s*$",
    re.IGNORECASE,
)
_ISSUES_PRIOR_FINITE_RE = re.compile(
    r"\b(?:reviews|raises|addresses|discusses|highlights|faces|resolves|notes|lists|covers|tackles|ignores|"
    r"studies|examines|identifies|evaluates|monitors|assesses|weighs|considers|flags|mentions|avoids|"
    r"was|were|is|are|has|have|had|did|does|do)\b",
    re.IGNORECASE,
)
_NON_WORD = r"[^a-z0-9'\u2019\n]+"
_SEP_GAP = r"(?:[^a-z0-9'\u2019\n]+(?:[a-z0-9'\u2019]+[^a-z0-9'\u2019\n]+){0,14})"
_SUBCLAUSE_GAP = r"(?:[^a-z0-9'\u2019\n,;]+(?:[a-z0-9'\u2019]+[^a-z0-9'\u2019\n,;]+){0,10})"
_NON_TERMINAL_ABBREVS: frozenset[str] = frozenset(
    {
        "dr", "mr", "mrs", "ms", "mx", "prof", "sen", "rep", "gov", "pres",
        "dep", "commr", "insp", "cllr", "actg",
        "chmn", "chm", "dir", "mgr", "exec", "asst", "assoc", "supt", "atty", "amb",
        "secy", "treas", "gen", "adm", "col", "maj", "capt", "lt", "lieut",
        "sgt", "cpl", "cmdr", "brig", "rev", "hon", "jr", "sr", "st", "ste",
        "esq", "messrs", "mmes", "fr", "dept", "div", "dist", "assn", "bros",
        "inc", "corp", "ltd", "co", "plc", "llc", "et", "al",
        "govt", "intl", "natl", "univ", "inst", "vs", "etc", "cf", "fig", "figs",
        "vol", "vols", "pp", "ref", "eq", "approx", "ed", "eds",
        "jan", "feb", "apr", "jun", "jul", "aug", "sep", "sept", "oct", "nov", "dec",
        "mon", "tue", "tues", "wed", "thu", "thur", "thurs",
        "mt", "ft", "ave", "blvd", "rd", "sq", "bldg", "ver",
    }
)
_TIMEZONE_TOKENS: frozenset[str] = frozenset(
    {
        "est", "edt", "cst", "cdt", "mst", "mdt", "pst", "pdt", "gmt", "utc",
        "et", "ct", "mt", "pt", "bst", "cet", "cest", "jst", "hkt", "sgt",
    }
)
_TIMEZONE_FULL_WORDS: frozenset[str] = frozenset({"time", "daylight", "standard", "zone"})
_COUNTRY_NOUN_DOTTED: frozenset[str] = frozenset({"u.s", "u.k", "e.u", "u.n"})
_COUNTRY_FOLLOW_STOP: frozenset[str] = frozenset(
    {
        "the", "a", "an", "no", "not", "this", "that", "these", "those",
        "it", "he", "she", "they", "we", "you", "there", "here",
        "today", "yesterday", "tomorrow", "however", "meanwhile", "later",
        "then", "also", "moreover", "furthermore", "additionally",
        "in", "on", "at", "by", "for", "from", "with", "under", "after",
        "before", "during", "since", "until", "while", "when", "if", "as",
    }
)
_US_COUNTRY_POLICY_NOUNS: frozenset[str] = frozenset(
    {
        "change", "changes", "cut", "cuts", "hike", "hikes", "move", "moves", "shift", "shifts",
        "easing", "tightening", "action", "actions", "pause", "hold", "stimulus",
        "recession", "slowdown", "inflation", "deflation", "growth", "unemployment",
        "surprise", "upside", "downside", "decision", "decisions",
    }
)
_CORP_OR_CITATION_ABBREVS: frozenset[str] = frozenset({"inc", "corp", "ltd", "co", "plc", "llc", "al"})
_DOMAIN_SUFFIX_RE = re.compile(r"\.(?:com|org|gov|edu|net|io|cn)\b", re.IGNORECASE)
_CORP_CONT_VERBS: frozenset[str] = frozenset(
    {
        "said", "says", "reported", "announced", "released", "issued", "approved",
        "is", "was", "were", "has", "have", "had", "will", "would", "noted", "added",
        "holds", "held", "rose", "fell", "gained", "dropped",
    }
)
_PRENOMINAL_TIME_DETS: frozenset[str] = frozenset(
    {"a", "an", "the", "its", "this", "that", "these", "those", "their", "his", "her", "our", "your"}
)
_COUNTRY_REPORT_VERBS: frozenset[str] = frozenset(
    {
        "say", "says", "saying", "said",
        "tell", "tells", "telling", "told",
        "report", "reports", "reported",
        "note", "notes", "noted",
        "warn", "warns", "warned",
        "state", "states", "stated",
        "claim", "claims", "claimed",
        "write", "writes", "wrote",
        "indicate", "indicates", "indicated",
        "suggest", "suggests", "suggested",
        "explain", "explains", "explained",
        "confirm", "confirms", "confirmed",
        "announce", "announces", "announced",
        "believe", "believes", "believed",
        "think", "thinks", "thought",
        "know", "knows", "knew",
        "show", "shows", "showed",
        "prove", "proves", "proved",
        "verify", "verifies", "verified",
        "expect", "expects", "expected",
        "deny", "denies", "denied",
        "doubt", "doubts", "doubted",
        "that", "whether", "about", "regarding", "concerning", "over",
    }
)
_US_LOCATIVE_PREPS: frozenset[str] = frozenset(
    {"in", "at", "from", "to", "across", "within", "throughout", "into", "outside", "inside"}
)
_EMPTY_LOC_PRONOUNS: frozenset[str] = frozenset(
    {
        "nothing", "none", "anything", "something", "everything", "nobody", "anyone", "everyone", "neither",
        "section", "sections", "part", "parts", "clause", "clauses", "paragraph", "paragraphs",
        "sentence", "sentences", "line", "lines", "detail", "details", "text", "draft", "language",
        "wording", "passage", "reference", "provision", "provisions", "item", "items", "chart", "table",
        "footnote", "appendix", "copy", "version", "page", "summary", "article", "chapter",
    }
)
_CLAUSE_FINITE_VERB_RE = re.compile(
    r"\b(?:was|were|is|are|has|have|had|did|does|do|will|would|shall|should|can|could|may|might|must|"
    r"came|come|comes|arrived|arrives|appeared|appears|went|made|gave|took|received|receives|sent|found|"
    r"wrote|said|says|told|asked|began|ended|remained|remains|stayed|stays|became|becomes|"
    r"approved|passed|announced|released|enacted|issued|published|adopted|decided|confirmed|rejected|"
    r"vetoed|signed|rallied|fell|rose|jumped|dropped|occurred|happened|failed|declined|refused)\b",
    re.IGNORECASE,
)
_SUBORD_CONJ_START: frozenset[str] = frozenset(
    {"until", "before", "till", "after", "when", "while", "if", "unless", "since", "although", "though"}
)
_HYPOTHETICAL_OR_IRREALIS_RE = re.compile(
    r"(?:假设|假定|假如|倘若|模拟|演练|举例|假设情形|假设场景|"
    r"\b(?:hypothetical|hypothetically|suppose|supposing|imagine|imagining|in\s+theory|theoretically|"
    r"counterfactual|what\s+if|for\s+example|for\s+instance|as\s+an\s+example|illustrative|"
    r"simulation|simulated|scenario|scenarios|thought\s+experiment|dry[- ]run|mock|test\s+case|"
    r"were\s+the\s+(?:fed|board|fomc)|had\s+the\s+(?:fed|board|fomc))\b)",
    re.IGNORECASE,
)
_BRIDGE_TAIL_CUE_RE = re.compile(
    r"\b(?:approv|pass|enact|effect|releas|publi|announc|complet|adopt|decid|sign|confirm|support|implement|"
    r"h[eo]ld|conven|cut|rais|occur|happen|ratif|grant|issu|launch|review|discuss|consider|evaluat|clear|"
    r"true|accur|real|genuin|authent|offici|valid|fals|start|meet|address|follow|come|arriv|forthcom|enter|"
    r"verif|final|settl|legitim|execut)[a-z]*\b|\b(?:for|into|be|to)\b|[\u4e00-\u9fff]",
    re.IGNORECASE,
)
_BENIGN_THIRD_PARTY_NEG_CONTEXT_RE = re.compile(
    r"(?:\b(?:with\s+)?no\s+(?:[a-z0-9.'\u2019-]+\s+){1,4}"
    r"(?:involvement|role|participation|input|sign-?off|backing|influence|authorization)\b|"
    r"\b(?:denied|denies|rejects|rejected|disavowed|disavows|excluded|excludes|ruled\s+out|without)\s+"
    r"(?:any\s+|all\s+)?(?:[a-z0-9.'\u2019-]+\s+){0,4}"
    r"(?:involvement|role|participation|input|sign-?off|backing|influence|link|connection|coordination|collaboration)\b)",
    re.IGNORECASE,
)
_FED_ASIDE_COMMA_CONTRAST_RE = re.compile(
    r",\s*(?:and\s+)?(?:not|rather\s+than)\b([^,.;:!?()\n]{1,72})(?=,)",
    re.IGNORECASE,
)
_FED_ASIDE_PAREN_CONTRAST_RE = re.compile(
    r"\(\s*(?:not|rather\s+than)\b([^()\n]{1,72})\)",
    re.IGNORECASE,
)
_NON_ENTITY_NEG_ASIDE_WORDS_RE = re.compile(
    r"\b(?:approved|released|issued|published|announced|enacted|passed|adopted|decided|confirmed|ratified|"
    r"finalized|implemented|executed|effective|active|settled|verified|authenticated|true|accurate|real|"
    r"genuine|authentic|valid|official|legitimate|binding|final|authorized|false|bogus|spurious|fake|"
    r"yet|actually|really|truly|officially|formally|legally|independently|fully|wholly|entirely|completely|"
    r"ever|all|only|always|release|statement|announcement|decision|report|draft|notice|vote)\b",
    re.IGNORECASE,
)
_CONTRASTIVE_THIRD_PARTY_ENTITY_RE = re.compile(
    r"\b(?:treasury|ecb|european\s+central\s+bank|boe|bank\s+of\s+england|boj|bank\s+of\s+japan|"
    r"pboc|pbc|imf|bis|oecd|snb|rba|boc|hkma|mas|senate|congress|white\s+house|parliament|"
    r"government|ministry|reporters|journalists|media|staff|analysts|traders|blackrock)\b",
    re.IGNORECASE,
)
_CONTRASTIVE_CONNECTOR_WORDS = frozenset({"of", "for", "and", "the", "on", "in", "de", "la", "&"})


def _aside_is_contrastive_third_party_entity(raw_body: str) -> bool:
    body = " ".join(raw_body.split()).strip(" ,.;:!?()\"'“‘”’")
    if not body:
        return False
    if re.match(r"^(?:by\s+)?(?:a|an|any)\b", body, re.IGNORECASE):
        return False
    core = re.sub(r"^(?:by\s+)?(?:the\s+)?", "", body, flags=re.IGNORECASE).strip()
    if not core:
        return False
    tokens = core.split()
    if len(tokens) > 6 or _NON_ENTITY_NEG_ASIDE_WORDS_RE.search(core):
        return False
    if _CONTRASTIVE_THIRD_PARTY_ENTITY_RE.search(core):
        return True
    sig_tokens = [t.strip(".,'\"()&") for t in tokens if t.lower() not in _CONTRASTIVE_CONNECTOR_WORDS]
    if not sig_tokens:
        return False
    return all(bool(t) and t[0].isupper() for t in sig_tokens)


def _strip_benign_neg_context(text: str) -> str:
    cleaned = _BENIGN_THIRD_PARTY_NEG_CONTEXT_RE.sub(" ", text)

    def _repl(m: re.Match[str]) -> str:
        return " " if _aside_is_contrastive_third_party_entity(m.group(1)) else m.group(0)

    cleaned = _FED_ASIDE_COMMA_CONTRAST_RE.sub(_repl, cleaned)
    return _FED_ASIDE_PAREN_CONTRAST_RE.sub(_repl, cleaned)


_FED_CONTEXTUAL_DISTINCTION_RE = re.compile(
    r"(?:^(?:not|no|without|neither|nor|rather\s+than|instead\s+of|independent\s+of|unrelated\s+to|unlike|absent|free\s+of|excluding)\b|"
    r"^(?:denying|denied|denies|rejecting|rejected|excluding|excluded|ruled\s+out|referring\s+to|referencing|citing|noting|contrasting(?:\s+with)?|distinguishing(?:\s+from)?|reviewing|mentioning)\b|"
    r"^(?:(?:a|an|the|any)\s+)?separate\s+(?:[a-z0-9.'\u2019-]+\s+){0,3}(?:review|statement|report|note|briefing|release|announcement|memo|study|action|decision|policy|meeting|hearing|probe|inquiry)\b|"
    r"^(?:(?:a|an|the|any|no|without)\s+)?(?:[a-z0-9.'\u2019-]+\s+){0,3}(?:involvement|role|participation|input|sign-?off|backing|influence|authorization)\b)",
    re.IGNORECASE,
)
_FED_CONTEXT_CLAUSE_MASK_RE = re.compile(
    r"(?:\b(?:with\s+)?no\s+[a-z0-9.'\u2019-]{2,24}\s+(?:involvement|role|participation|input|sign-?off|backing|influence)\b|"
    r"\b(?:without|despite|amid|following|after|before|unlike|independent\s+of|separate\s+from|contrary\s+to|"
    r"denying|denied|rejecting|excluding|referencing|referring\s+to|citing|noting|reviewing|mentioning|"
    r"contrasting(?:\s+with)?|distinguishing(?:\s+from)?)\s+(?:any\s+|an?\s+|the\s+)?"
    r"(?:separate\s+|earlier\s+|previous\s+|prior\s+)?"
    r"[a-z0-9.'\u2019-]{2,24}(?:\s+[a-z0-9.'\u2019-]{2,24}){0,2}\s+"
    r"(?:involvement|role|participation|input|review|statement|report|note|briefing|release|announcement|decision|policy|action)\b)",
    re.IGNORECASE,
)
_FED_TRANSITIVE_CONTEXT_VERB_RE = re.compile(
    r"^(?:denied|denies|rejected|rejects|excluded|excludes|ruled\s+out|cited|cites|noted|notes|"
    r"referenced|references|mentioned|mentions|reviewed|reviews|contrasted|contrasts|addressed|addresses|"
    r"discussed|discusses|dismissed|dismisses|clarified|clarifies|declined|compared|distinguished)\b",
    re.IGNORECASE,
)
_FED_BENIGN_CONTEXT_NOUN_RE = re.compile(
    r"^(?:the|an?|its|their|our|separate|earlier|previous|prior|recent|upcoming|foreign|other)?\s*"
    r"(?:[a-z0-9.'\u2019-]{2,24}\s+){0,2}"
    r"(?:review|statement|report|note|briefing|release|announcement|memo|study|action|decision|policy|reaction|commentary)\b",
    re.IGNORECASE,
)
_TRAILING_QUOTE_CHARS = "\"'”’»"
_LEADING_QUOTE_CHARS = "\"'“‘«"
_CLAUSE_NEG_OR_FUT_PREFIX_BODY = (
    r"\b(?:not|never|cannot|won['\u2019]t|shan['\u2019]t|can['\u2019]t|ain['\u2019]t|no\s+longer|none|nothing|neither|nor|"
    r"(?:was|were|is|are|has|have|had|did|does|do|will|would|shall|should|can|could|may|might|must|need)"
    r"(?:\s+not|n['\u2019]t)|"
    r"declined|refused|failed|yet|"
    r"will|shall|would|may|might|could|going\s+to|about\s+to|expected\s+to|slated\s+to|scheduled\s+to|"
    r"set\s+to|due\s+to|poised\s+to|plans?\s+to|planning\s+to|intends?\s+to|proposes?\s+to|aims?\s+to|seeks?\s+to|yet\s+to|"
    r"(?:it|they|we|he|she|you|board|fomc|fed)['\u2019]ll)"
)
_CLAUSE_NEG_OR_FUT_SCAN_RE = re.compile(_CLAUSE_NEG_OR_FUT_PREFIX_BODY + r"\b", re.IGNORECASE)
_CLAUSE_NEG_OR_FUT_PREFIX_RE = re.compile(_CLAUSE_NEG_OR_FUT_PREFIX_BODY + r"\s*$", re.IGNORECASE)
_INTERROGATIVE_TEXT_RE = re.compile(
    r"^\s*(?:[\"'“‘«(\[{（【]\s*)*(?:(?:on|in|at|by|for|from|to|with|under|during|about|regarding|as\s+to)\s+)?(?:"
    r"(?:was|were|is|are|has|have|had|did|does|do|can|could|should|would|shall)\s+[a-z\u4e00-\u9fff]|"
    r"(?:whether|who|whom|whose|which)\b|"
    r"what\s+(?:(?:time|day|date|month|year|quarter|hour|minute|part|section|portion|version|action|policy|decision|step|report|rate|level|number|share|percent)\s+)?"
    r"(?:was|were|is|are|has|have|had|did|does|do|will|would|can|could|should|may|might|shall)\b|"
    r"(?:when|where|why|how(?:\s+(?:many|much|long|often|far|soon))?)\s+"
    r"(?:was|were|is|are|has|have|had|did|does|do|will|would|can|could|should|may|might|shall)\b"
    r")",
    re.IGNORECASE,
)
_INTERROGATIVE_CN_RE = re.compile(
    r"(?:是否|能否|可否|会否|会不会|有没有|是不是|什么时候|什么时间|何时|几时|哪一天|哪天|哪日|哪周|哪月|哪年|几号|几点|"
    r"为何|为什么|怎么会|怎样|如何|哪里|哪儿|哪个|哪些|哪项|哪位|谁|吗(?:\s*$|[，。；])|呢(?:\s*$|[，。；]))"
)
_FUTURE_SCHEDULE_RE = re.compile(
    r"(?:将于|拟于|计划于|定于|预计于|将在|即将|预告|拟召开|定档|排期|"
    r"明日|次日|后天|后日|下周|下月|下个月|明年|今年底|年底前|月底前|"
    r"将[\u4e00-\u9fff]{0,4}(?:召开|举行|发布|宣布|公告|实施|落地|生效|公布|签署|推出|启动|审议|表决|批准|通过|获批|采纳|完成|印发)|"
    r"拟[\u4e00-\u9fff]{0,4}(?:召开|举行|发布|宣布|公告|实施|落地|生效|公布|签署|推出|启动|批准|通过)|"
    r"(?:如果|若|一旦|倘若|如获|如被|如能)[\u4e00-\u9fff]{0,4}(?:批准|通过|发布|公布|宣布|落地|生效|实施|完成)|"
    r"\b(?:tomorrow|next\s+(?:week|month|quarter|year)|upcoming|scheduled\s+(?:for|to)|slated\s+for|"
    r"(?:approved|cleared|scheduled|slated|earmarked|prepared|ready|set)\s+(?:[a-z0-9'\u2019-]+\s+){0,8}"
    r"(?:for\s+(?!immediate\b)(?:[a-z]+\s+){0,2}"
    r"(?:release|released|publication|published|issuance|issued|issue|announcement|announced|implementation|implemented)|"
    r"to\s+be\s+(?:released|published|issued|announced|implemented))|"
    r"pending\s+(?:release|publication|issuance|announcement|approval)|"
    r"(?:before|until|till)" + _SUBCLAUSE_GAP +
    r"(?:(?:is|are|has\s+been|gets?|being|will\s+be|shall\s+be|should\s+be|may\s+be|might\s+be|can\s+be|could\s+be|would\s+be|must\s+be|is\s+to\s+be)\s+"
    r"(?:released|announced|approved|issued|enacted|published|adopted|decided|confirmed|completed|held|effective)|"
    r"(?:(?:can|could|may|might|will|would|shall|should|must)\s+)?(?:release|announce|approve|issue|enact|publish|adopt|decide|confirm|complete|hold)|"
    r"(?:releases|announces|approves|issues|enacts|publishes|adopts|decides|confirms|completes|holds)|"
    r"(?:releasing|announcing|approving|issuing|enacting|publishing|adopting))|"
    r"after" + _SUBCLAUSE_GAP +
    r"(?:(?:is|are|has\s+been)\s+(?:released|announced|approved|issued|enacted|published|adopted|decided|confirmed|completed|effective)|"
    r"(?:releases|announces|approves|issues|enacts|publishes|adopts|decides|confirms|completes|holds))"
    r"(?=[^;\n]{0,160},\s*[^;\n]{0,160}\b(?:will|shall|would|may|might|could|going\s+to|expected\s+to)\b)|"
    r"(?:prior\s+to|ahead\s+of)(?:\s+(?:the|its|a|an))?\s+"
    r"(?:release|announcement|approval|issuance|enactment|publication|decision|releasing|announcing|approving|issuing)|"
    r"(?:if|when|once|unless|whether|assuming|provided\s+that|should|in\s+case)" + _SEP_GAP +
    r"(?:announced|announces|approved|approves|passed|adopted|adopts|released|releases|published|publishes|"
    r"enacted|enacts|decided|decides|signed|confirmed|implemented|issued|issues|effective|completed|held|convened)|"
    r"to[- ]be[- ](?:announced|approved|released|published|decided|enacted|confirmed|determined)|"
    r"pre[- ](?:announced|approved|released)|"
    r"(?:will|shall|would|may|might|could|going\s+to|about\s+to|expected\s+to|slated\s+to|scheduled\s+to|set\s+to|due\s+to|poised\s+to|"
    r"plans?\s+to|planning\s+to|intends?\s+to|proposes?\s+to|aims?\s+to|seeks?\s+to|yet\s+to)" + _SEP_GAP +
    r"(?:held|announced|announce|approved|approve|passed|pass|adopted|adopt|released|release|"
    r"published|publish|enacted|enact|decided|decide|signed|sign|confirmed|confirm|implemented|implement|"
    r"launched|launch|started|start|issued|issue|effective|take\s+effect|come\s+into\s+effect|enter\s+into\s+force|"
    r"convene|meet|cut|raise|address|discuss|consider|review|evaluate|determine|follow|come|arrive)|"
    r"(?:would|will|shall|should|might|could)\s+(?:be\s+)?(?:follow|followed|come|arrive|forthcoming)|"
    r"expected\s+to\s+follow|to\s+follow|"
    r"(?:will|shall)" + _SEP_GAP + r"be" + _SEP_GAP +
    r"(?:held|announced|approved|passed|adopted|released|published|enacted|decided|signed|confirmed|implemented|issued|effective|addressed|discussed|considered|reviewed)|"
    r"(?:to|set\s+to|due\s+to|poised\s+to)" + _SEP_GAP + r"be" + _SEP_GAP +
    r"(?:held|announced|approved|passed|adopted|released|published|enacted|decided|signed|confirmed|implemented|issued|effective))\b)",
    re.IGNORECASE,
)
_STATUS_NEG_PREDICATE_WORDS_STR = (
    r"(?:true|accurate|real|genuine|authentic|authenticated|verified|confirmed|ratified|"
    r"finalized|valid|official|effective|active|settled|legitimate|binding|final|authorized|executed)"
)
_STATUS_NEG_PHRASE_STR = (
    r"(?:not|never|hardly|scarcely)\s+"
    r"(?:(?:actually|really|truly|officially|formally|legally|publicly|independently|fully|wholly|yet|ever|even|so)\s+){0,4}"
    + _STATUS_NEG_PREDICATE_WORDS_STR
    + r"|"
    r"(?:not|never)\s+(?:an?\s+|any\s+)?(?:[a-z0-9'\u2019-]+\s+){0,2}"
    + _STATUS_NEG_PREDICATE_WORDS_STR
    + r"(?:\s+(?:release|statement|announcement|report|decision|approval|order|document|notice))?"
)
_NEGATED_OCC_RE = re.compile(
    r"(?:尚未|尚待|有待|暂未|暂不|仍未|仍待|亟待|并未|并不|无望|落空|"
    r"未能|没有|不再|被否|被拒|否决|驳回|拒绝|不予|暂停|中止|终止|取消|撤回|搁置|暂缓|推迟|延期|"
    r"待[\u4e00-\u9fff]{0,4}(?:批准|通过|审批|核准|审议|落地|实施|生效|公布|宣布|表决|定)|"
    r"(?:未|没|没有|并未|并不|暂未|尚未|仍未|不|不再|无|绝非|并非)[\u4e00-\u9fff]{0,4}"
    r"(?:获|获批|批准|通过|实施|落地|生效|召开|举行|签署|签约|发布|公布|宣布|公告|达成|完成|采纳|认可|支持|核准|审批|表决|落实|印发|能|曾|予|会|符合)|"
    r"\b(?:(?:not|never|hardly|barely|scarcely|rarely|seldom|no\s+longer|none|nothing|neither|nor|cannot|won['\u2019]t|shan['\u2019]t|can['\u2019]t|ain['\u2019]t|"
    r"(?:was|were|is|are|has|have|had|did|does|do|will|would|shall|should|can|could|may|might|must|need)"
    r"(?:\s+not|n['\u2019]t))" + _SEP_GAP +
    r"(?:approve|approves|approved|pass|passed|enact|enacts|enacted|effective|take\s+effect|come\s+into\s+effect|"
    r"release|releases|released|publish|publishes|published|announce|announces|announced|complete|completed|"
    r"adopt|adopts|adopted|decide|decides|decided|sign|signed|confirm|confirmed|support|supported|"
    r"implement|implemented|hold|held|convene|convened|cut|raise|occur|occurred|happen|happened|ratify|ratified|"
    r"grant|granted|issue|issues|issued|launch|launched)|"
    r"(?:(?<!\bthe\s)(?<!\bits\s)(?<!\btheir\s)(?<!\bour\s)(?<!\bhis\s)(?<!\bher\s)(?<!\bthis\s)(?<!\bthat\s)(?<!\ba\s)(?<!\ban\s)\bno|(?<!\ba\s)(?<!\bvery\s)(?<!\bquite\s)\b(?:few|little))\b(?!-)(?:" + _NON_WORD + r"(?:[a-z0-9'\u2019]+" + _NON_WORD + r"){0,6}(?:was|were|has|have|had|is|are|been))?" + _SEP_GAP +
    r"(?:approve|approves|approved|pass|passed|enact|enacts|enacted|effective|"
    r"release|releases|released|publish|publishes|published|announce|announces|announced|complete|completed|"
    r"adopt|adopts|adopted|decide|decides|decided|sign|signed|confirm|confirmed|issue|issues|issued|granted)|"
    r"(?:pending|awaiting)" + _SEP_GAP + r"(?:approval|decision|review|clearance|announcement|release)|"
    r"remains?\s+under\s+(?:review|discussion|consideration|evaluation)|"
    r"(?:declined|refused|failed|yet)" + _SEP_GAP + r"to" + _SEP_GAP +
    r"(?:approve|pass|enact|release|publish|announce|adopt|decide|sign|confirm|implement|issue|launch|cut|raise)|"
    r"without(?:" + _NON_WORD + r"(?:[a-z0-9'\u2019]+" + _NON_WORD + r"){0,3})(?:approv(?:al|ing)|announce(?:ment|ing)|confirm(?:ation|ing)|enact(?:ment|ing))|"
    r"un[- ]?(?:approved|announced|published|released|enacted|confirmed|adopted|decided|completed|signed|implemented|authenticated|verified|ratified|finalized|settled|executed)|"
    r"non[- ]?(?:approved|binding|effective|official|genuine)|"
    r"not[- ]yet[- ](?:approved|announced|published|released|enacted|confirmed|effective|ratified|finalized)|"
    r"disapproved|ineffective|not\s+approved|failed\s+to|rejected|rejects|denied|denies|"
    r"cancelled|canceled|suspended|withdrawn|postponed|delayed|vetoed|declined|refused|blocked|halted|"
    r"debunks?|debunked|refutes?|refuted|disputes?|disputed|disavows?|disavowed|retracts?|retracted|"
    r"contradicts?|contradicted|fabricated|hoax|unfounded|baseless|misreported|misattributed|falsely|fake|erroneous|"
    r"incorrect|inaccurate|untrue|bogus|spurious|mistaken|unconfirmed|unsubstantiated|falsehood|misinformation|disinformation|"
    + _STATUS_NEG_PHRASE_STR
    + r"|(?:is|was|are|were|proved|deemed|found)\s+false|false\s+(?:headline|report|claim|story|rumor|statement|news))\b)",
    re.IGNORECASE,
)
_FUT_ANCHOR_RE = re.compile(
    r"(?:[将拟如若明次后下今年月一倘计定预排]|"
    r"\b(?:tomorrow|next|upcoming|scheduled|slated|approved|cleared|earmarked|prepared|ready|set|pending|"
    r"before|until|till|after|prior|ahead|if|when|once|unless|whether|assuming|provided|should|would|will|"
    r"shall|may|might|could|going|about|expected|poised|plans?|planning|intends?|proposes?|aims?|seeks?|yet|"
    r"due|to|in\s+case|pre[- ]?\w+))",
    re.IGNORECASE,
)
_NEG_ANCHOR_RE = re.compile(
    r"(?:[未没不无绝非尚待有亟否拒撤搁延暂]|"
    r"\b(?:not|never|hardly|barely|scarcely|rarely|seldom|no|none|nothing|neither|nor|cannot|"
    r"(?:wasn|weren|isn|aren|hasn|haven|hadn|didn|doesn|don|won|shan|wouldn|shouldn|couldn|mustn|needn|ain|can)['\u2019]t|"
    r"few|little|pending|awaiting|remains?|declined|refused|"
    r"failed|yet|without|disapproved|ineffective|rejected|rejects|denied|denies|cancelled|canceled|suspended|"
    r"withdrawn|postponed|delayed|vetoed|blocked|halted|debunks?|debunked|refutes?|refuted|disputes?|disputed|"
    r"disavows?|disavowed|retracts?|retracted|contradicts?|contradicted|fabricated|hoax|unfounded|baseless|"
    r"misreported|misattributed|falsely|fake|erroneous|incorrect|inaccurate|untrue|bogus|spurious|mistaken|"
    r"unconfirmed|unsubstantiated|unauthenticated|unverified|unratified|unfinalized|unsettled|unexecuted|"
    r"non-genuine|non-official|falsehood|misinformation|disinformation|false|dismissed|discredited|myth|"
    r"(?:un|non|not)[- ]?(?:approved|announced|published|released|enacted|confirmed|adopted|decided|"
    r"completed|signed|implemented|binding|effective))\b)",
    re.IGNORECASE,
)
_SENTENCE_REFUTES_CLAIM_RE = re.compile(
    r"\b(?:hoax|debunks?|debunked|refutes?|refuted|disputes?|disputed|disavows?|disavowed|retracts?|retracted|"
    r"denied|denies|deny|rejected|rejects|reject|contradicts?|contradicted|dismissed(?:\s+as)?|discredited|"
    r"fabricated|fake|bogus|spurious|untrue|incorrect|inaccurate|erroneous|unfounded|baseless|misreported|"
    r"misattributed|unverified|unconfirmed|unsubstantiated|unauthenticated|unratified|unfinalized|"
    r"false(?:hood)?|misinformation|disinformation|myth|"
    + _STATUS_NEG_PHRASE_STR + r"|"
    r"(?:did|do|does)\s+not\s+(?:happen|occur|release|issue|announce|publish|exist)|"
    r"(?:was|were|is|are|has|have|had)\s+(?:not|never)\s+(?:been\s+)?(?:released|issued|announced|published|approved|adopted|enacted|happened|occurred)|"
    r"(?:wasn|weren|isn|aren|hasn|haven|hadn|didn|doesn|don|won|shan|wouldn|shouldn|couldn|ain|can)['\u2019]t\s+"
    r"(?:been\s+)?(?:be\s+)?(?:released|issued|announced|published|approved|adopted|enacted|true|accurate|real|genuine|confirmed|valid|official|happen|happened|occur|occurred)|"
    r"never\s+(?:happened|occurred|released|issued|announced|published))\b",
    re.IGNORECASE,
)
_RATE_ACTION_NEG_OR_FUT_RE = re.compile(
    r"\b(?:did|do|does|will|would|shall|should|can|could|may|might)\s+"
    r"(?:not\s+|n['\u2019]t\s+)?(?:cut|raise|hike|lower|hold|keep|leave|maintain|change|adjust|alter|pause)\s+"
    r"(?:[a-z0-9'\u2019-]+\s+){0,4}(?:rates?|borrowing\s+costs?|benchmarks?|targets?|policy)\b",
    re.IGNORECASE,
)
_QUOTED_CLAIM_PREFIX_RE = re.compile(
    r"^(?:the\s+|that\s+|this\s+|a\s+|an\s+)?"
    r"(?:headline|claim|rumor|report|post|story|title|article|statement|it|that|which)\s*"
    r"(?:said|says|read|reads|stated|states|claimed|claims|alleged|alleges|circulated|:)?\s*",
    re.IGNORECASE,
)
_NON_PUBLIC_INTERNAL_RE = re.compile(
    r"\b(?:internal[- ]only|internally(?:\s+only)?|approved\s+internally|internally\s+approved|"
    r"issued\s+internally|released\s+internally|"
    r"for\s+internal\s+(?:use|review|approval|circulation|distribution|discussion|reference|purposes?)\b|"
    r"not\s+for\s+(?:public\s+)?(?:release|publication|distribution)|"
    r"(?:internal|preliminary|staff|draft)\s+approval)\b",
    re.IGNORECASE,
)
_POS_DIR_RE = re.compile(r"(?:支持|补贴|减税|突破|批准|中标|签约|增长|降息|降准|扩产|利好|复苏|\b(?:cut\s+rates|approve|approved)\b)", re.IGNORECASE)
_NEG_DIR_RE = re.compile(r"(?:处罚|立案|制裁|加息|收紧|下滑|停产|违约|亏损|风险提示|终止|限制|\b(?:raise\s+rates|sanctions?|sanctioned)\b)", re.IGNORECASE)


def _prev_words_bounded(line: str, start: int, end: int, *, max_chars: int = 80) -> tuple[list[str], str]:
    """Return bounded preceding stripped tokens and slice in O(1) time."""
    win_start = max(start, end - max_chars)
    prefix = line[win_start:end].strip()
    if not prefix:
        return [], ""
    words = [
        w.strip("\"'([{（【“‘;,:-—–")
        for w in prefix.split()
        if w.strip("\"'([{（【“‘;,:-—–")
    ]
    return words, prefix


def _is_non_terminal_dot(
    line: str,
    start: int,
    dot_idx: int,
    next_word_start: int,
    has_comma_in_sent: bool,
    *,
    has_prev_verb: bool | None = None,
    has_hard_punc: bool | None = None,
    verb_cache: list[int] | None = None,
) -> bool:
    n = len(line)
    min_j = max(start, dot_idx - 64)
    j = dot_idx - 1
    while j >= min_j and not line[j].isspace():
        j -= 1
    if j >= start and not line[j].isspace():
        return True
    raw_slice = line[j + 1 : dot_idx]
    tok = raw_slice.lstrip("\"'([{（【“‘;,:-—–")
    tok_start = j + 1 + (len(raw_slice) - len(tok))
    if not tok:
        if dot_idx > start and line[dot_idx - 1].isspace() and (dot_idx + 1 >= n or line[dot_idx + 1] != "."):
            win_end_e = min(n, dot_idx + 1 + 160)
            hard_end_e = win_end_e
            if has_hard_punc is not False:
                for hd in "。！？!?":
                    pos = line.find(hd, dot_idx + 1, win_end_e)
                    if pos != -1 and pos < hard_end_e:
                        hard_end_e = pos
            has_sanitized_anchor = bool(
                re.search(r"(?:@|://)\s+$", line[max(start, dot_idx - 16) : dot_idx])
                or (dot_idx + 1 < n and line[dot_idx + 1] in _TRAILING_QUOTE_CHARS)
            )
            if has_sanitized_anchor and _CLAUSE_FINITE_VERB_RE.search(line[next_word_start:hard_end_e]):
                return False
        return True

    m_end = next_word_start
    m_lim = min(n, next_word_start + 32)
    while m_end < m_lim and line[m_end].isalpha():
        m_end += 1
    next_word = line[next_word_start:m_end]
    next_low = next_word.lower()

    if "." not in tok and "@" not in tok and "://" not in tok:
        if tok.isdigit() and len(tok) <= 2 and tok_start == start:
            return True
        fast_word = tok.rsplit("-", 1)[-1] if "-" in tok else tok
        if not fast_word:
            return True
        fast_word_low = fast_word.lower()
        if fast_word_low not in _CORP_OR_CITATION_ABBREVS and (
            (len(fast_word) == 1 and fast_word.isalpha()) or fast_word_low in _NON_TERMINAL_ABBREVS
        ):
            return True
    elif tok.lower() in ("a.m", "p.m") and next_low in _TIMEZONE_TOKENS:
        return True

    # Bounded O(1) lookahead to closing comma / next delimiter (preserve hard_char so ?/？ isn't stripped)
    win_end = min(n, dot_idx + 1 + 160)
    hard_end = win_end
    if has_hard_punc is not False:
        for hd in "。！？!?":
            pos = line.find(hd, dot_idx + 1, win_end)
            if pos != -1 and pos < hard_end:
                hard_end = pos
    hard_char = line[hard_end] if hard_end < n else ""

    comma_after = -1
    comma_followed_lower = False
    if has_comma_in_sent:
        comma_after = line.find(",", dot_idx + 1, hard_end)
        if comma_after != -1:
            q = comma_after + 1
            while q < hard_end and line[q].isspace():
                q += 1
            if q < hard_end and "a" <= line[q] <= "z":
                comma_followed_lower = True
                if tok[0].isupper() and tok.lower() not in ("a.m", "p.m"):
                    between_words = [
                        w.strip("\"'.,()[]{}（）【】“‘;:-—–")
                        for w in line[dot_idx + 1 : comma_after].split()
                    ]
                    between_alpha = [w for w in between_words if w and w[0].isalpha()]
                    if len(between_alpha) <= 10 and all(
                        w[0].isupper() or w.lower() in {"of", "the", "and", "at", "for", "on", "by"}
                        for w in between_alpha
                    ):
                        return True

    prev_words_cache: list[str] | None = None

    def _get_prev_words() -> list[str]:
        nonlocal prev_words_cache
        if prev_words_cache is None:
            prev_words_cache, _ = _prev_words_bounded(line, start, tok_start, max_chars=80)
        return prev_words_cache

    def _has_prev_verb() -> bool:
        if has_prev_verb is not None:
            return has_prev_verb
        if verb_cache is not None:
            if verb_cache[0] == -2 or (verb_cache[0] >= 0 and verb_cache[0] < start):
                m_vb = _CLAUSE_FINITE_VERB_RE.search(line, start)
                if m_vb is None:
                    verb_cache[0] = -1
                    verb_cache[1] = -1
                else:
                    verb_cache[0] = m_vb.start()
                    verb_cache[1] = m_vb.end()
            return verb_cache[0] != -1 and verb_cache[1] <= dot_idx
        return bool(_CLAUSE_FINITE_VERB_RE.search(line[start:dot_idx]))

    sent_head_slice = line[start : min(dot_idx, start + 32)].lstrip("\"'([{（【")
    sent_first_word = sent_head_slice.split(None, 1)[0].lower() if sent_head_slice else ""
    if "." in tok:
        tok_low = tok.lower()
        if tok_low in ("a.m", "p.m"):
            if next_low in _TIMEZONE_TOKENS:
                return True
            tz_peek = [
                w.strip("\"'.,()[]{}（）【】“‘;:-—–?!？！。，；：").lower()
                for w in line[next_word_start : min(n, next_word_start + 64)].split()[:5]
            ]
            if any(tw in _TIMEZONE_FULL_WORDS or tw in _TIMEZONE_TOKENS for tw in tz_peek):
                return True
            if sent_first_word in _SUBORD_CONJ_START and (not _has_prev_verb()):
                return True
            prev_words = _get_prev_words()
            tail_to_hard = line[next_word_start:hard_end].rstrip()
            if (hard_char in ("?", "？") or tail_to_hard.endswith(("?", "？"))) and (
                next_word[:1].islower()
                or (not _CLAUSE_FINITE_VERB_RE.search(tail_to_hard))
                or (len(prev_words) >= 2 and prev_words[-2].lower() in {"at", "around", "by", "before", "after", "until", "till", "from", "since"})
            ):
                return True
            if (
                len(prev_words) >= 2
                and prev_words[-1][:1].isdigit()
                and prev_words[-2].lower() in _PRENOMINAL_TIME_DETS
            ):
                return True
            if comma_followed_lower and comma_after != -1 and next_low not in _COUNTRY_FOLLOW_STOP:
                between_slice = line[dot_idx + 1 : comma_after]
                between_alpha = [
                    w.strip("\"'.,()[]{}（）【】“‘;:-—–")
                    for w in between_slice.split()
                ]
                between_alpha = [w for w in between_alpha if w and w[0].isalpha()]
                if len(between_alpha) <= 14 and not _CLAUSE_FINITE_VERB_RE.search(between_slice):
                    return True
            return False
        if tok_low in _COUNTRY_NOUN_DOTTED:
            prev_words = _get_prev_words()
            if len(prev_words) < 2 or prev_words[-1].lower() != "the":
                return True
            if next_low in _COUNTRY_FOLLOW_STOP:
                return False
            if comma_followed_lower:
                return True
            prev_anchor = prev_words[-2].lower().rstrip(",")
            if prev_anchor == "of" or prev_anchor in _COUNTRY_REPORT_VERBS:
                return True
            if prev_anchor in _US_LOCATIVE_PREPS and len(prev_words) >= 3:
                head_w = prev_words[-3].lower().rstrip(",")
                if head_w in _EMPTY_LOC_PRONOUNS:
                    return True
                if not _has_prev_verb():
                    has_neg_det = any(
                        w.lower().rstrip(",") in {"no", "not", "none", "neither", "nothing", "few", "little"}
                        for w in prev_words[:-2]
                    )
                    if has_neg_det and head_w not in _US_COUNTRY_POLICY_NOUNS:
                        return True
            return False
        if tok_low == "d.c":
            if (
                next_low in _TIMEZONE_FULL_WORDS
                or next_low in _TIMEZONE_TOKENS
                or next_word[:1].islower()
                or hard_char in ("?", "？")
            ):
                return True
            prev_words = _get_prev_words()
            if len(prev_words) >= 2 and prev_words[-1].lower().rstrip(",") in ("in", "at", "from", "to", "washington"):
                return False
            return True
        tail_to_hard_s = line[next_word_start:hard_end]
        if ("@" in tok or "://" in tok or _DOMAIN_SUFFIX_RE.search(tok)) and _CLAUSE_FINITE_VERB_RE.search(tail_to_hard_s):
            return False
        return True

    if "@" in tok or "://" in tok:
        if _CLAUSE_FINITE_VERB_RE.search(line[next_word_start:hard_end]):
            return False
        return True
    if tok.isdigit() and len(tok) <= 2 and tok_start == start:
        return True
    word = tok.rsplit("-", 1)[-1] if "-" in tok else tok
    if not word:
        return True
    word_low = word.lower()
    if word_low in _CORP_OR_CITATION_ABBREVS and _CLAUSE_FINITE_VERB_RE.search(line[next_word_start:hard_end]):
        prev_verb_present = _has_prev_verb()
        starts_new_subj = next_word[:1].isupper() or next_low in {
            "the", "a", "an", "no", "fomc", "federal", "nvidia", "markets", "banks", "officials",
        }
        starts_det_clause = next_low in {"the", "a", "an", "no"}
        starts_neg_phrase = sent_first_word.rstrip(",") in {
            "no", "none", "details", "update", "report", "note", "comments", "comment",
        }
        is_et_al = word_low == "al" and bool(re.search(r"\bet\s*$", line[max(start, tok_start - 8) : tok_start], re.I))
        if (prev_verb_present or is_et_al or starts_det_clause or starts_neg_phrase) and starts_new_subj and not (next_word.islower() and next_low in _CORP_CONT_VERBS):
            return False
    if len(word) == 1 and word.isalpha():
        return True
    if word_low in _NON_TERMINAL_ABBREVS:
        return True
    return False


def _strip_balanced_parens(raw_text: str) -> str:
    if not any(op in raw_text for op in "([{（【"):
        return raw_text
    spans: list[tuple[int, int]] = []
    depth = 0
    top_start = -1
    for i, ch in enumerate(raw_text):
        if ch in "([{（【":
            if depth == 0:
                top_start = i
            depth += 1
        elif ch in ")]}）】" and depth > 0:
            depth -= 1
            if depth == 0:
                spans.append((top_start, i + 1))
    if not spans:
        return raw_text
    out: list[str] = []
    prev = 0
    for s, e in spans:
        out.append(raw_text[prev:s])
        out.append(" ")
        prev = e
    out.append(raw_text[prev:])
    return "".join(out)


_COORDINATING_NEW_CLAUSE_RE = re.compile(
    r"^(?:and|but|however|meanwhile|though|yet)\s+(?:the|a|an|fomc|federal|fed|nvidia|officials|it|they)\b",
    re.IGNORECASE,
)
_ASIDE_BRIDGE_TOKENS: frozenset[str] = frozenset(
    {"be", "have been", "been", "not", "officially", "formally", "ever", "immediately", "soon", "tomorrow", "later"}
)


def _strip_negated_comma_asides(sentence: str) -> list[str]:
    """Bounded linear helper retained for internal callers; main matching uses strict O(n) single-pass."""
    parts = sentence.split(",")
    if len(parts) < 3:
        return []
    out: list[str] = []
    active_neg: str | None = None
    for j, seg in enumerate(parts):
        seg_s = seg.strip()
        if active_neg is not None and seg_s:
            out.append(f"{active_neg} {seg_s}")
            if j + 1 < len(parts) and len(seg_s.split()) <= 3:
                nxt_s = parts[j + 1].strip()
                if nxt_s:
                    out.append(f"{active_neg} {seg_s} {nxt_s}")
            if seg_s.lower() in _ASIDE_BRIDGE_TOKENS:
                active_neg = f"{active_neg} {seg_s}"[-72:]
            elif _COORDINATING_NEW_CLAUSE_RE.match(seg_s) and _CLAUSE_FINITE_VERB_RE.search(seg_s):
                active_neg = None
        tail_seg = seg[-64:]
        if _CLAUSE_NEG_OR_FUT_PREFIX_RE.search(tail_seg):
            active_neg = tail_seg.strip()
    return out


def _split_outside_parens_with_flags(raw_text: str, hard_delims: str, *, split_dots: bool) -> list[tuple[str, bool]]:
    out: list[tuple[str, bool]] = []
    for line in raw_text.splitlines():
        if not line.strip():
            continue
        if (not split_dots or "." not in line) and not any(hd in line for hd in hard_delims):
            piece = line.strip()
            out.append((piece, piece.endswith(("?", "？"))))
            continue
        paren_depth = 0
        start = 0
        has_comma = False
        has_hard_punc = any(hd in line for hd in "。！？!?")
        verb_cache = [-2, -1]
        n = len(line)
        idx = 0
        while idx < n:
            ch = line[idx]
            if ch in "([{（【":
                paren_depth += 1
            elif ch in ")]}）】":
                paren_depth = max(0, paren_depth - 1)
            elif paren_depth == 0 and ch == ",":
                has_comma = True
            elif paren_depth == 0 and ch in hard_delims:
                is_q = ch in "?？"
                piece = line[start:idx].strip()
                while idx + 1 < n and line[idx + 1] in hard_delims:
                    if line[idx + 1] in "?？":
                        is_q = True
                    idx += 1
                if piece:
                    out.append((piece, is_q))
                start = idx + 1
                has_comma = False
            elif split_dots and paren_depth == 0 and ch == ".":
                k_after_q = idx + 1
                while k_after_q < n and line[k_after_q] in _TRAILING_QUOTE_CHARS:
                    k_after_q += 1
                k = k_after_q
                while k < n and line[k].isspace():
                    k += 1
                k_content = k
                while k_content < n and line[k_content] in _LEADING_QUOTE_CHARS:
                    k_content += 1
                if k > k_after_q and k_content < n and (line[k_content].isalpha() or "\u4e00" <= line[k_content] <= "\u9fff"):
                    if not _is_non_terminal_dot(
                        line,
                        start,
                        idx,
                        k_content,
                        has_comma,
                        has_hard_punc=has_hard_punc,
                        verb_cache=verb_cache,
                    ):
                        end_slice = k_after_q if k_after_q > idx + 1 else idx
                        piece = line[start:end_slice].strip()
                        if piece:
                            out.append((piece, piece.endswith(("?", "？"))))
                        start = k
                        has_comma = False
            idx += 1
        tail = line[start:].strip()
        if tail:
            out.append((tail, tail.endswith(("?", "？"))))
    return out


def _split_outside_parens(raw_text: str, hard_delims: str, *, split_dots: bool) -> list[str]:
    return [piece for piece, _ in _split_outside_parens_with_flags(raw_text, hard_delims, split_dots=split_dots)]


def _split_sentences_with_flags(raw_text: str) -> list[tuple[str, bool]]:
    return _split_outside_parens_with_flags(raw_text, "。！？!?", split_dots=True)


def _split_sentences(raw_text: str) -> list[str]:
    return [piece for piece, _ in _split_sentences_with_flags(raw_text)]


def _sentence_matches_candidates(pattern: re.Pattern[str], sentence: str) -> bool:
    prefilter = (
        _FUT_ANCHOR_RE
        if pattern is _FUTURE_SCHEDULE_RE
        else (_NEG_ANCHOR_RE if pattern is _NEGATED_OCC_RE else None)
    )
    if prefilter is not None:
        m_pre = prefilter.search(sentence)
        if m_pre is None:
            return False
        if pattern.search(sentence, max(0, m_pre.start() - 24)):
            return True
    elif pattern.search(sentence):
        return True
    stripped = _strip_balanced_parens(sentence)
    if stripped != sentence:
        if prefilter is not None:
            m_pre_s = prefilter.search(stripped)
            if m_pre_s is not None and pattern.search(stripped, max(0, m_pre_s.start() - 24)):
                return True
        elif pattern.search(stripped):
            return True
    if pattern not in (_FUTURE_SCHEDULE_RE, _NEGATED_OCC_RE) or "," not in stripped:
        return False
    prefix_matches = list(_CLAUSE_NEG_OR_FUT_SCAN_RE.finditer(stripped))
    if not prefix_matches:
        return False
    parts = stripped.split(",")
    if len(parts) < 3:
        return False
    active_neg: str | None = None
    pm_idx = 0
    pm_len = len(prefix_matches)
    seg_start = 0
    seen_2: set[tuple[str, str]] = set()
    seen_3: set[tuple[str, str, str]] = set()
    for j, seg in enumerate(parts):
        seg_end = seg_start + len(seg)
        seg_s = seg.strip()
        if active_neg is not None and seg_s:
            has_tail = bool(_BRIDGE_TAIL_CUE_RE.search(seg_s))
            if has_tail:
                k2 = (active_neg, seg_s)
                if k2 not in seen_2:
                    seen_2.add(k2)
                    if pattern.search(f"{active_neg} {seg_s}"):
                        return True
            if j + 1 < len(parts) and len(seg_s.split()) <= 3:
                nxt_s = parts[j + 1].strip()
                if nxt_s and (has_tail or _BRIDGE_TAIL_CUE_RE.search(nxt_s)):
                    k3 = (active_neg, seg_s, nxt_s)
                    if k3 not in seen_3:
                        seen_3.add(k3)
                        if pattern.search(f"{active_neg} {seg_s} {nxt_s}"):
                            return True
            if seg_s.lower() in _ASIDE_BRIDGE_TOKENS:
                active_neg = f"{active_neg} {seg_s}"[-72:]
            elif _COORDINATING_NEW_CLAUSE_RE.match(seg_s) and _CLAUSE_FINITE_VERB_RE.search(seg_s):
                active_neg = None
        tail_start = max(seg_start, seg_end - 64)
        while pm_idx < pm_len and prefix_matches[pm_idx].end() <= tail_start:
            pm_idx += 1
        if pm_idx < pm_len and prefix_matches[pm_idx].start() < seg_end:
            tail_seg = seg[-64:]
            if _CLAUSE_NEG_OR_FUT_PREFIX_RE.search(tail_seg):
                active_neg = tail_seg.strip()
        seg_start = seg_end + 1
    return False


def _strip_question_parens(raw_text: str) -> tuple[str, bool]:
    """Strip parenthetical spans that contain question marks or interrogative phrasing."""
    if not any(op in raw_text for op in "([{（【"):
        return raw_text, False
    spans: list[tuple[int, int]] = []
    depth = 0
    top_start = -1
    for i, ch in enumerate(raw_text):
        if ch in "([{（【":
            if depth == 0:
                top_start = i
            depth += 1
        elif ch in ")]}）】" and depth > 0:
            depth -= 1
            if depth == 0:
                inner = raw_text[top_start + 1 : i]
                if (
                    "?" in inner
                    or "？" in inner
                    or _INTERROGATIVE_CN_RE.search(inner)
                    or _INTERROGATIVE_TEXT_RE.match(inner)
                ):
                    spans.append((top_start, i + 1))
    if not spans:
        return raw_text, False
    out: list[str] = []
    prev = 0
    for s, e in spans:
        out.append(raw_text[prev:s])
        out.append(" ")
        prev = e
    out.append(raw_text[prev:])
    return "".join(out), True


def _is_question_sentence(sentence: str, end_q: bool) -> bool:
    if end_q or sentence.rstrip().endswith(("?", "？")):
        return True
    if _INTERROGATIVE_TEXT_RE.match(sentence) or _INTERROGATIVE_CN_RE.search(sentence):
        return True
    return False


def _has_valid_issues_verb(text: str) -> bool:
    return bool(_valid_issues_verb_matches(text))


def _sentence_has_occurrence_cue(s_occ: str, *, tuple_only: bool = False) -> bool:
    if tuple_only:
        if _TUPLE_PUBLICATION_CUE_RE.search(s_occ):
            return True
    else:
        if _OCCURRENCE_CUE_RE.search(s_occ):
            return True
    return _has_valid_issues_verb(s_occ)


def _is_quoted_or_attributed_claim(s_txt: str) -> bool:
    if not any(ch in s_txt for ch in "\"'“”‘’«»"):
        return False
    stripped = s_txt.strip()
    if not stripped:
        return False
    core = _QUOTED_CLAIM_PREFIX_RE.sub("", stripped).strip().rstrip(".,;:!?")
    if len(core) >= 2 and core[0] in "\"'“‘«" and core[-1] in "\"'”’»":
        return True
    if re.search(r"[\"“'‘][^\"”'’]{4,}[\"”'’]\s*(?:,\s*)?(?:it|the\s+\w+|that|which)?\s*(?:claimed|alleged|read|stated|said|circulated)\b", stripped, re.I):
        return True
    if re.search(r"[\"“'‘][^\"”'’]{0,96}\b(?:fomc\s+(?:statement|minutes)|released|issued|announced|published)\b[^\"”'’]{0,96}[\"”'’]", stripped, re.I):
        return True
    return False


def _sentence_is_realized_occurrence(s_txt: str, is_q: bool, *, tuple_only: bool = False) -> bool:
    if _is_question_sentence(s_txt, is_q):
        return False
    if _sentence_matches_candidates(_HYPOTHETICAL_OR_IRREALIS_RE, s_txt):
        return False
    if _sentence_matches_candidates(_NON_PUBLIC_INTERNAL_RE, s_txt):
        return False
    s_check = _strip_benign_neg_context(s_txt)
    if _OCCURRENCE_CUE_RE.search(s_check) and _RATE_ACTION_NEG_OR_FUT_RE.search(s_check):
        s_check = _RATE_ACTION_NEG_OR_FUT_RE.sub(" ", s_check)
    if _sentence_matches_candidates(_NEGATED_OCC_RE, s_check):
        return False
    if _sentence_matches_candidates(_FUTURE_SCHEDULE_RE, s_check):
        return False
    s_occ, _ = _strip_question_parens(s_txt)
    if tuple_only:
        return _sentence_has_occurrence_cue(s_occ, tuple_only=True)
    return _sentence_has_occurrence_cue(s_occ, tuple_only=False)


def _iter_non_refuted_clauses(
    clause_flags: Sequence[tuple[str, bool]],
    *,
    tuple_only: bool = False,
) -> list[tuple[int, str, bool, bool]]:
    """Evaluate clause realization while suppressing quoted release claims whenever a sentence refutes a claim."""
    out: list[tuple[int, str, bool, bool]] = []
    quote_flags = [_is_quoted_or_attributed_claim(s_txt) for s_txt, _ in clause_flags]
    any_refutes_claim = False
    if any(quote_flags):
        any_refutes_claim = any(
            _SENTENCE_REFUTES_CLAIM_RE.search(_strip_benign_neg_context(s_txt))
            or ((not is_quote) and _sentence_matches_candidates(_NEGATED_OCC_RE, _strip_benign_neg_context(s_txt)))
            for (s_txt, _), is_quote in zip(clause_flags, quote_flags)
        )
    for c_idx, ((s_txt, is_q), is_quote) in enumerate(zip(clause_flags, quote_flags)):
        is_quote_refuted = any_refutes_claim and is_quote
        realized = (not is_quote_refuted) and _sentence_is_realized_occurrence(s_txt, is_q, tuple_only=tuple_only)
        out.append((c_idx, s_txt, is_q, realized))
    return out


def _matches_per_sentence(
    pattern: re.Pattern[str],
    raw_text: str,
    *,
    _sent_flags: Sequence[tuple[str, bool]] | None = None,
) -> bool:
    parts = list(_sent_flags) if _sent_flags is not None else (_split_sentences_with_flags(raw_text) or [(raw_text, False)])
    for p, _ in parts:
        if _sentence_matches_candidates(pattern, p):
            return True
    return False


def infer_direction_and_cues(title: str, summary: str) -> tuple[str, bool, bool]:
    """Deterministically infer (direction, has_rumor_cue, has_occurrence_cue) from sanitized text."""
    clean_t = sanitize_utf8_text(str(title or "")).strip()
    clean_s = sanitize_utf8_text(str(summary or "")).strip()
    if not clean_s or clean_s.casefold() == clean_t.casefold():
        blob = clean_t
    elif not clean_t:
        blob = clean_s
    else:
        blob = f"{clean_t}\n{clean_s}"
    has_rumor = bool(_RUMOR_CUE_RE.search(blob))
    sent_flags = _split_sentences_with_flags(blob) or [(blob, blob.rstrip().endswith(("?", "？")))]
    has_occ = any(realized for _, _, _, realized in _iter_non_refuted_clauses(sent_flags, tuple_only=False))

    clauses = _split_outside_parens(blob, "，。；;！？!?", split_dots=False) or [blob]
    pos = any(
        _POS_DIR_RE.search(c)
        and (not _matches_per_sentence(_NEGATED_OCC_RE, c))
        and (not _matches_per_sentence(_FUTURE_SCHEDULE_RE, c))
        for c in clauses
    )
    neg = bool(_NEG_DIR_RE.search(blob))
    if pos and neg:
        direction = "mixed"
    elif pos:
        direction = "positive"
    elif neg:
        direction = "negative"
    elif has_occ:
        direction = "neutral"
    else:
        direction = "unknown"
    return direction, has_rumor, has_occ


def compute_v3_canonical_key(
    subject: str | None,
    action: str | None,
    object_name: str | None,
    report_period: str | None,
    evidence_id: str,
) -> tuple[str, bool]:
    """Strictly require complete non-empty 4-tuple + comparable non-empty report_period for merging."""
    s = subject.strip().lower() if isinstance(subject, str) and subject.strip() else None
    a = action.strip().lower() if isinstance(action, str) and action.strip() else None
    o = object_name.strip().lower() if isinstance(object_name, str) and object_name.strip() else None
    p = report_period.strip().lower() if isinstance(report_period, str) and report_period.strip() else None
    if s is not None and a is not None and o is not None and p is not None:
        key = hashlib.sha256(canonical([s, a, o, p]).encode("utf-8")).hexdigest()
        return key, True
    return evidence_id, False


def normalize_to_v3_event(
    *,
    source_id: str,
    source_tier: str,
    source_license: str,
    locator: str,
    title: str,
    summary: str,
    published_at: str,
    received_at: str,
    run_id: str,
    source_timezone: str | None = None,
    subject: str | None = None,
    action: str | None = None,
    object_name: str | None = None,
    report_period: str | None = None,
    raw_time_span: str | None = None,
    event_date: str | None = None,
    event_date_end: str | None = None,
    date_precision: str | None = None,
    impact_sectors: Sequence[str] | None = None,
    impact_level: str = "unknown",
    direction: str | None = None,
    has_occurrence_cue: bool | None = None,
    is_official_reschedule: bool = False,
    record_kind: str = "formal",
    taxonomy: V2Taxonomy | None = None,
) -> dict[str, Any] | None:
    """Normalize a raw event row into a V3 store dict preserving full 4-tuple and reschedule flags."""
    sid_clean = str(source_id or "").strip()
    if sid_clean.lower() in FORBIDDEN_EVENT_SOURCES:
        raise Invalid(f"forbidden_source_id:{sid_clean}")
    if source_tier == "tier_a_official" and sid_clean not in ALLOWED_TIER_A_OFFICIAL_SOURCES:
        raise Invalid(f"unauthorized_tier_a_source:{sid_clean}")
    tax = taxonomy if taxonomy is not None else load_v2_taxonomy()
    raw_title = sanitize_utf8_text(str(title or "")).strip()
    raw_summary = sanitize_utf8_text(str(summary or raw_title)).strip()

    # Resolve sectors BEFORE stripping CNINFO stock wrapper (company name may carry sector cues).
    sectors_tuple, _ = resolve_impact_sectors(
        list(impact_sectors) if impact_sectors is not None else None,
        f"{raw_title} {raw_summary}",
        tax,
    )

    if sid_clean == "cninfo_disclosure":
        clean_title = strip_stock_codes_for_sector_aggregation(raw_title)
        clean_summary = strip_stock_codes_for_sector_aggregation(raw_summary)
    else:
        clean_title = sanitize_news_wire_prefix(raw_title)
        clean_summary = sanitize_news_wire_prefix(raw_summary) or clean_title
    if not clean_title:
        clean_title = clean_summary
    if not clean_title:
        return None
    clean_title = text(clean_title, "title", 512).strip()
    clean_summary = text(clean_summary or clean_title, "summary", 2000).strip()

    tz_name = source_timezone or DEFAULT_SOURCE_TIMEZONES.get(sid_clean) or "Asia/Shanghai"
    pub_iso = normalize_utc_key(published_at)
    rec_iso = normalize_utc_key(received_at)

    if date_precision in ("month", "month_conservative_estimate", "quarter", "relative"):
        if date_precision not in ALLOWED_DATE_PRECISIONS:
            raise Invalid(f"invalid_date_precision:{date_precision}")
        timing_raw_span = raw_time_span or event_date or date_precision
        timing_event_date = event_date
        timing_event_date_end = event_date_end
        timing_prec = date_precision
        timing_needs_ver = True
    else:
        timing = extract_event_timing(
            f"{clean_title}\n{clean_summary}",
            published_at=pub_iso,
            source_timezone=tz_name,
            explicit_raw_time_span=raw_time_span,
            explicit_event_date=event_date,
            explicit_date_precision=date_precision,
            explicit_event_date_end=event_date_end,
        )
        timing_raw_span = timing.raw_time_span
        timing_event_date = timing.event_date
        timing_event_date_end = timing.event_date_end
        timing_prec = timing.date_precision
        timing_needs_ver = timing.needs_verification

    safe_locator_in = sanitize_utf8_text(str(locator or "")).strip()
    raw_dig = digest({"source_id": sid_clean, "locator": safe_locator_in, "title": raw_title, "summary": raw_summary, "published_at": pub_iso})
    safe_locator = sanitize_cninfo_locator(safe_locator_in, raw_dig) if sid_clean == "cninfo_disclosure" else safe_locator_in
    evidence_id = digest(
        {"source_id": sid_clean, "locator": safe_locator, "title": clean_title, "summary": clean_summary, "published_at": pub_iso}
    )

    subj_clean = sanitize_utf8_text(subject).strip() if isinstance(subject, str) and subject.strip() else None
    act_clean = sanitize_utf8_text(action).strip() if isinstance(action, str) and action.strip() else None
    obj_clean = sanitize_utf8_text(object_name).strip() if isinstance(object_name, str) and object_name.strip() else None
    rep_clean = sanitize_utf8_text(report_period).strip() if isinstance(report_period, str) and report_period.strip() else None
    if has_occurrence_cue is not None and type(has_occurrence_cue) is not bool:
        raise Invalid("invalid_boolean_flag:has_occurrence_cue")
    if type(is_official_reschedule) is not bool:
        raise Invalid("invalid_boolean_flag:is_official_reschedule")
    canon_key, exact_4tuple = compute_v3_canonical_key(subj_clean, act_clean, obj_clean, rep_clean, evidence_id)
    inferred_dir, has_rumor, has_occ = infer_direction_and_cues(clean_title, clean_summary)
    if has_occurrence_cue is None and subj_clean is not None and sid_clean in ("fed_press", "nvidia_ir"):
        matched_4t, tuple_decl_occ = _check_official_4tuple_occurrence(sid_clean, clean_title)
        if matched_4t and not tuple_decl_occ:
            has_occ = False
    final_dir = direction if direction in ("positive", "negative", "neutral", "mixed") else inferred_dir
    final_occ = has_occurrence_cue if has_occurrence_cue is not None else has_occ

    # Assign default impact levels for Tier A official releases, but NEVER fabricate occurrence cues when absent.
    if source_tier == "tier_a_official":
        if sid_clean in ("fed_press", "bls_macro") and impact_level == "unknown":
            impact_level = "high"
        elif impact_level == "unknown":
            impact_level = "medium"

    needs_ver = bool(timing_needs_ver or (source_tier == "tier_b_fast_news"))
    ev_digest = digest(
        canonical(
            {
                "evidence_id": evidence_id,
                "title": clean_title,
                "summary": clean_summary,
                "published_at": pub_iso,
            }
        )
    )

    return {
        "record_kind": record_kind,
        "evidence_id": evidence_id,
        "evidence_digest": ev_digest,
        "source_id": sid_clean,
        "source_tier": source_tier,
        "source_license": sanitize_utf8_text(str(source_license)).strip(),
        "locator": safe_locator,
        "title": clean_title,
        "summary": clean_summary,
        "source_timezone": tz_name,
        "published_at": pub_iso,
        "received_at": rec_iso,
        "raw_time_span": timing_raw_span,
        "event_date": timing_event_date,
        "event_date_end": timing_event_date_end,
        "date_precision": timing_prec,
        "subject": subj_clean,
        "action": act_clean,
        "object_name": obj_clean,
        "report_period": rep_clean,
        "canonical_key": canon_key,
        "exact_4tuple": exact_4tuple,
        "impact_sectors": list(sectors_tuple),
        "impact_level": impact_level,
        "direction": final_dir,
        "has_rumor_cue": has_rumor,
        "has_occurrence_cue": final_occ,
        "is_official_reschedule": bool(is_official_reschedule),
        "needs_verification": needs_ver,
        "run_id": run_id,
    }


def _candidate_to_v3_event_dict(
    cand: NormalizedEventCandidate,
    *,
    source_tier: str,
    record_kind: str = "formal",
    taxonomy: V2Taxonomy | None = None,
) -> dict[str, Any] | None:
    """Fix the V2 trap by propagating full 4-tuple and is_official_reschedule onto V3 records."""
    return normalize_to_v3_event(
        source_id=cand.source_id,
        source_tier=source_tier,
        source_license=cand.source_license,
        locator=cand.locator,
        title=cand.title,
        summary=cand.summary,
        published_at=cand.published_at,
        received_at=cand.received_at,
        run_id=cand.run_id,
        source_timezone=cand.source_timezone,
        subject=cand.subject,
        action=cand.action,
        object_name=cand.object_name,
        report_period=cand.report_period,
        raw_time_span=cand.raw_time_span,
        event_date=cand.event_date,
        event_date_end=cand.event_date_end,
        date_precision=cand.date_precision,
        impact_sectors=cand.impact_sectors,
        impact_level=cand.impact_level,
        is_official_reschedule=cand.is_official_reschedule,
        record_kind=record_kind,
        taxonomy=taxonomy,
    )


def build_bls_api_request(as_of_utc: str) -> dict[str, Any]:
    """Build BLS Public Data v1 POST request dynamically spanning prior & current year."""
    as_of_dt = instant(as_of_utc)
    end_yr = as_of_dt.year
    start_yr = end_yr - 1
    body = json.dumps(
        {
            "seriesid": list(BLS_SERIES_IDS),
            "startyear": str(start_yr),
            "endyear": str(end_yr),
        }
    ).encode("ascii")
    return {
        "endpoint_id": "bls_public_api_v1",
        "source_id": "bls_macro",
        "method": "POST",
        "host": "api.bls.gov",
        "port": 443,
        "path": "/publicAPI/v1/timeseries/data/",
        "redirect": False,
        "body": body,
        "headers": {
            "Accept": "application/json",
            "Content-Type": "application/json",
            "User-Agent": daily_live.SEC_USER_AGENT,
        },
    }


def _conservative_bls_release_utc(year: int, month: int) -> tuple[str, str]:
    """Conservative release date/UTC (20th of following month 13:30Z) when feed lacks exact release day."""
    rel_year = year + 1 if month == 12 else year
    rel_month = 1 if month == 12 else month + 1
    obs_date = f"{year:04d}-{month:02d}-01"
    rel_utc = f"{rel_year:04d}-{rel_month:02d}-20T13:30:00.000000Z"
    return obs_date, rel_utc


def parse_bls_api_observations(
    body: bytes,
    *,
    received_at: str,
    run_id: str,
    record_kind: str = "formal",
    taxonomy: V2Taxonomy | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Parse BLS API JSON into (macro_observations, v3_macro_events) with conservative release timestamps."""
    tax = taxonomy if taxonomy is not None else load_v2_taxonomy()
    rec_utc = normalize_utc_key(received_at)
    cutoff_dt = instant(rec_utc)
    payload = parse_json_bytes_strict(body, parse_decimal=False)
    if not isinstance(payload, dict) or payload.get("status") != "REQUEST_SUCCEEDED":
        raise Invalid("invalid_bls_api_envelope")
    results = payload.get("Results")
    series_list = results.get("series") if isinstance(results, dict) else None
    if not isinstance(series_list, list):
        raise Invalid("invalid_bls_series_list")

    macro_obs: list[dict[str, Any]] = []
    events: list[dict[str, Any]] = []
    for series in series_list:
        if not isinstance(series, dict):
            continue
        sid = str(series.get("seriesID", "")).strip()
        if sid not in BLS_SERIES_IDS:
            continue
        meta = _BLS_META[sid]
        for row in series.get("data", ()):
            if not isinstance(row, dict):
                continue
            yr_raw, per_raw, val_raw = row.get("year"), row.get("period"), row.get("value")
            if not (isinstance(per_raw, str) and re.fullmatch(r"M(?:0[1-9]|1[0-2])", per_raw)):
                continue
            try:
                yr = int(str(yr_raw))
                mon = int(per_raw[1:])
                val_dec = Decimal(str(val_raw).strip())
            except Exception:
                continue
            if not val_dec.is_finite():
                continue
            val_clean = str(val_dec)
            obs_date, rel_utc = _conservative_bls_release_utc(yr, mon)
            if instant(rel_utc) > cutoff_dt:
                continue
            period_key = f"{yr:04d}-{per_raw}"
            macro_obs.append(
                {
                    "series_id": sid,
                    "region": "US",
                    "period_key": period_key,
                    "observation_date": obs_date,
                    "value": val_clean,
                    "unit": meta["unit"],
                    "released_at": rel_utc,
                    "source_id": "bls_macro",
                    "source_license": OFFICIAL_SOURCE_LICENSES["bls_macro"],
                }
            )
            ev = normalize_to_v3_event(
                source_id="bls_macro",
                source_tier="tier_a_official",
                source_license=OFFICIAL_SOURCE_LICENSES["bls_macro"],
                locator=f"https://www.bls.gov/news.release/#{sid}_{period_key}",
                title=f"{meta['label_zh']}（{yr}年{mon:02d}月）：{val_clean}",
                summary=f"美国劳工统计局发布{meta['label_zh']} {period_key} 数据，数值为 {val_clean}。",
                source_timezone="America/New_York",
                published_at=rel_utc,
                received_at=rec_utc,
                run_id=run_id,
                subject="BLS",
                action="release",
                object_name=sid,
                report_period=period_key,
                raw_time_span=f"{yr:04d}-{mon:02d}(conservative_est_20th)",
                event_date=rel_utc[:10],
                date_precision="month_conservative_estimate",
                impact_level="high",
                direction="neutral",
                has_occurrence_cue=False,
                record_kind=record_kind,
                taxonomy=tax,
            )
            if ev is not None:
                events.append(ev)
    return macro_obs, events


_FUTURE_PUBLICATION_BLOCK_RE = re.compile(
    r"(?:将于|拟于|计划于|定于|预计于|将在|即将|预告|拟召开|拟|计划|预期|有望|"
    r"明日|次日|后天|后日|下周|下月|下个月|明年|月底|年底|季度|年内|近期|近日|"
    r"\b(?:tomorrow|next\s+(?:week|month|quarter|year)|upcoming|scheduled|slated|expected\s+to|"
    r"will\s+(?:be\s+)?(?:held|announce|announced|release|released|publish|published|launch|host|hold)|"
    r"to\s+(?:hold|host|announce|release|launch))\b)",
    re.IGNORECASE,
)
_ORDINAL_Q_MAP = {
    "1st": "1", "first": "1", "q1": "1",
    "2nd": "2", "second": "2", "q2": "2",
    "3rd": "3", "third": "3", "q3": "3",
    "4th": "4", "fourth": "4", "q4": "4",
}
_NVIDIA_EARNINGS_RE = re.compile(
    r"\bnvidia\s+announces\s+financial\s+results\s+for\s+"
    r"(first|second|third|fourth|1st|2nd|3rd|4th)\s+quarter"
    r"(?:\s+and)?(?:\s+fiscal(?:\s+year)?)?\s+(\d{4})\b",
    re.IGNORECASE,
)
_FOMC_STATEMENT_RE = re.compile(r"\bfederal\s+reserve\s+issues\s+fomc\s+statement\b|\bfomc\s+statement\b", re.IGNORECASE)
_FOMC_MINUTES_RE = re.compile(r"\bminutes\s+of\s+the\s+federal\s+open\s+market\s+committee\b|\bfomc\s+minutes\b", re.IGNORECASE)


_SUPERSEDED_REF_CLAUSE_RE = re.compile(
    r"\b(?:replacing|superseding|updating|amending|correcting|revising|replaces|supersedes)\b"
    r"(?:[^.;!?,\n]|,\s*\d{4}\b){0,96}",
    re.IGNORECASE,
)
_SESSION_PREFIX_HEAD = (
    r"\b(?:for|from|of|regarding|concerning|covering|following|about|after|upon|"
    r"at\s+(?:the\s+)?(?:conclusion|end|close)\s+of|"
    r"tied\s+to|in\s+connection\s+with|pursuant\s+to)\s+"
    r"(?:the\s+|its\s+|our\s+|their\s+|a\s+|an\s+)?"
)
_SESSION_WORDS_GAP = (
    r"(?:[a-z0-9'\u2019–—-]+(?:\.(?=\s*\d)|,\s*\d{4}\b)?\s+"
    r"(?!(?:after|following|for|from|upon|regarding|concerning)\b)){0,12}"
)
_SESSION_SINGLE_DATE_STR = (
    r"(?:[a-z]+\.?\s+\d{1,2}(?:(?:\s*,\s*|\s+)\d{4})?|"
    r"\d{1,2}\s+[a-z]+\.?(?:\s+\d{4})?|"
    r"\d{4}-\d{2}-\d{2})"
)
_SESSION_DATE_OR_RANGE_STR = (
    r"(?:"
    + _SESSION_SINGLE_DATE_STR
    + r"(?:\s*(?:[-–—]|to|and|through|thru)\s*"
    + _SESSION_SINGLE_DATE_STR
    + r")?|"
    r"[a-z]+\.?\s+\d{1,2}\s*(?:[-–—]|to|and|through|thru)\s*(?:[a-z]+\.?\s+)?\d{1,2}(?:(?:\s*,\s*|\s+)\d{4})?|"
    r"\d{1,2}\s*(?:[-–—]|to|and|through|thru)\s*\d{1,2}\s+[a-z]+\.?(?:\s+\d{4})?)"
)
_SESSION_NOUNS = r"\b(?:meeting|meetings|session|sessions|gathering|gatherings|conference|conferences|deliberations)\b"
_CONTEXT_SESSION_PREDATED_RE = re.compile(
    _SESSION_PREFIX_HEAD
    + r"(?:"
    + _SESSION_WORDS_GAP
    + r"(?:"
    + _SESSION_DATE_OR_RANGE_STR
    + r"|\b(?:19|20)\d{2}\b)\s+"
    + _SESSION_WORDS_GAP
    + _SESSION_NOUNS
    + r"(?:\s*\([^)]{1,64}\))?"
    + r"|"
    + _SESSION_WORDS_GAP
    + _SESSION_NOUNS
    + r"\s*\([^)]{1,64}\)"
    + r")",
    re.IGNORECASE,
)
_SESSION_MOD_ADV = (
    r"(?:(?:already|earlier|previously|recently|just|officially|formally|originally|initially|actually|reportedly|"
    r"late|early|shortly|immediately|promptly|finally|ultimately|subsequently|briefly|separately|unanimously)\s+)*"
)
_SESSION_WEEKDAY_PREFIX = (
    r"(?:(?:mon(?:day)?|tue(?:sday)?|wed(?:nesday)?|thu(?:rsday)?|fri(?:day)?|sat(?:urday)?|sun(?:day)?)\.?,?\s+)?"
)
_SESSION_VERB_DATE_SUFFIX_STR = (
    r"(?:held|ended|ending|concluded|convened|"
    r"(?:took|taken)\s+place|occurred|started|opened|(?:began|begun)|"
    r"ran|run|lasted|extended|continued|spanned|"
    r"wrapped\s+up|finished|met|adjourned)\s+"
    + _SESSION_MOD_ADV
    + r"(?:(?:on|from|during|between)\s+)?"
)
_CONTEXT_SESSION_DATE_RE = re.compile(
    _SESSION_PREFIX_HEAD
    + _SESSION_WORDS_GAP
    + _SESSION_NOUNS
    + r"(?:\s*,?\s+(?:(?:that|which)\s+)?(?:(?:was|were|has|have|had)\s+"
    + _SESSION_MOD_ADV
    + r"(?:been\s+"
    + _SESSION_MOD_ADV
    + r")?)?"
    + _SESSION_MOD_ADV
    + r"(?:(?:on|of|dated|from)\s+|"
    + _SESSION_VERB_DATE_SUFFIX_STR
    + r")?"
    + r"(?:the\s+(?:morning|afternoon|evening|night|close|end|start|beginning)\s+of\s+)?"
    + _SESSION_WEEKDAY_PREFIX
    + _SESSION_DATE_OR_RANGE_STR
    + r"\b)?",
    re.IGNORECASE,
)
_CONTEXT_COORDINATED_SESSION_CLAUSE_RE = re.compile(
    r"(?:,?\s*\b(?:and|while|where|when|as|which)\s+)?\b(?:the|its|our|their|this|that)\s+"
    + _SESSION_WORDS_GAP
    + _SESSION_NOUNS
    + r"\s*,?\s+(?:(?:that|which)\s+)?(?:(?:was|were|has|have|had)\s+"
    + _SESSION_MOD_ADV
    + r"(?:been\s+"
    + _SESSION_MOD_ADV
    + r")?)?"
    + _SESSION_MOD_ADV
    + _SESSION_VERB_DATE_SUFFIX_STR
    + r"(?:the\s+(?:morning|afternoon|evening|night|close|end|start|beginning)\s+of\s+)?"
    + _SESSION_WEEKDAY_PREFIX
    + _SESSION_DATE_OR_RANGE_STR
    + r"\b",
    re.IGNORECASE,
)
_EXPLICIT_UNRESOLVED_TEMPORAL_RE = re.compile(
    r"(?:\b(?:jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|may|jun(?:e)?|jul(?:y)?|"
    r"aug(?:ust)?|sep(?:t(?:ember)?)?|oct(?:ober)?|nov(?:ember)?|dec(?:ember)?)\.?\s+"
    r"(?:\d{1,2}(?:\s*[-–—]\s*\d{1,2})?(?:\s*,\s*\d{4})?|(?:19|20)\d{2})\b|"
    r"\b\d{1,2}\s+(?:jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|may|jun(?:e)?|jul(?:y)?|"
    r"aug(?:ust)?|sep(?:t(?:ember)?)?|oct(?:ober)?|nov(?:ember)?|dec(?:ember)?)\.?(?:\s+(?:19|20)\d{2})?\b|"
    r"\b(?:in|during|from|since|dated)\s+(?:the\s+year\s+)?(?:19|20)\d{2}\b|"
    r"\d{4}\s*年(?:\s*\d{1,2}\s*月)?|"
    r"\b(?:yesterday|last\s+(?:week|month|quarter|year)|earlier\s+(?:this|last)\s+(?:week|month|year))\b|"
    r"(?:去年|上月|上周|昨日|昨天))",
    re.IGNORECASE,
)


_DIRECT_TUPLE_PREMODIFIERS: frozenset[str] = frozenset(
    {
        "a", "an", "the", "its", "their", "our", "his", "her", "this", "that",
        "new", "latest", "official", "formal", "full", "final", "updated", "revised",
        "corrected", "amended", "supplemental", "supplementary", "interim", "unscheduled",
        "regular", "complete", "restated", "scheduled", "prepared", "signed", "adopted",
        "quarterly", "annual", "monthly", "daily", "current", "today", "today's", "todays",
        "officially", "formally", "publicly", "just", "now", "already", "also",
        "fomc", "monetary", "policy", "press", "emergency", "special", "joint",
        "january", "february", "march", "april", "may", "june", "july", "august",
        "september", "october", "november", "december", "jan", "feb", "mar", "apr",
        "jun", "jul", "aug", "sep", "sept", "oct", "nov", "dec",
        "first", "second", "third", "fourth", "1st", "2nd", "3rd", "4th",
    }
)
_PRE_TUPLE_PARTICIPLE_RE = re.compile(
    r"\b(?:referencing|citing|mentioning|quoting|discussing|reviewing|analyzing|examining|summarizing|"
    r"covering|describing|addressing|evaluating|assessing|interpreting|explaining|previewing|"
    r"outlining|revising|drafting|noting|highlighting|following|awaiting|expecting)\s+"
    r"(?:the\s+|a\s+|an\s+|its\s+|our\s+|their\s+|this\s+|that\s+)?$",
    re.IGNORECASE,
)
_PRE_TUPLE_PREPOSITION_ONLY_RE = re.compile(
    r"\b([a-z]+)\s+(?:of|to|for|on|about|regarding|concerning|into)\s+"
    r"(?:the\s+|a\s+|an\s+|its\s+|our\s+|their\s+|this\s+|that\s+)?$",
    re.IGNORECASE,
)
_TUPLE_ALLOWED_BEFORE_OF: frozenset[str] = frozenset({"text", "minutes"})
_TUPLE_POST_NOUN_ADJUNCT_RE = re.compile(
    r"^(?:schedule|schedules|calendar|calendars|agenda|agendas|draft|drafts|summary|summaries|"
    r"preview|previews|proposal|proposals|report|reports|update|updates|notice|notices|"
    r"plan|plans|review|reviews|analysis|analyses|guide|guidance|template|errata|faq|"
    r"commentary|highlights|questions|topics|details|timeline|timetable|date|dates|"
    r"deadline|format|outline|release|releases|publication|publications|announcement|announcements)\b",
    re.IGNORECASE,
)
_POST_TUPLE_PRENOMINAL_DET_RE = re.compile(
    r"(?:^|\s)(?:a|an|the|this|that|each|any|another|one|newly|recently)\s+$",
    re.IGNORECASE,
)
_POST_TUPLE_ADJ_NOUN_RE = re.compile(
    r"^(?:staff\s+report|report|reports|paper|papers|study|studies|memo|memos|note|notes|"
    r"article|articles|analysis|summary|schedule|calendar|draft|version|edition|text|guidance|update|document)\b",
    re.IGNORECASE,
)
_POST_TUPLE_SUBJECT_BREAK_RE = re.compile(
    r"(?:,\s*(?:and|but|while|whereas|though|although|yet|so)\b|[;:.!?]|"
    r"\b(?:and|or|but|yet|so|plus|while|whereas)\s+"
    r"(?:a|an|the|its|their|other|separate|additional|related|new|meeting|annual|quarterly|monthly|"
    r"policy|rate|rates|economic|minutes|report|guidance|statement|data)\b|"
    r"\b(?:and|or|but|yet|so|while|whereas)\s+[a-z]+\s+"
    r"(?:was|were|is|are|has|have|had|released|issued|published|announced|approved)\b|"
    r"\b(?:remains|remained|stays|stayed|under\s+review|under\s+discussion|under\s+consideration|"
    r"pending|awaiting|awaited|fed|federal\s+reserve|board|committee|fomc|nvidia|officials|policymakers|"
    r"chair|governor|banks|markets|they|it|we|he|she|after|before|while|during|since|until|unless|"
    r"when|if|whether|replacing|superseding|drafted|drafting|reviewed|reviewing|discussed|discussing|"
    r"referenced|cited|mentioned|quoted|analyzed|examined|summarized|covered|described|listed|"
    r"included|excerpted|reprinted|addressed|omitted|omits|cited|cites|delayed|scheduled|planned|"
    r"expected|reports|reported|said|says|noted|notes|wrote)\b)",
    re.IGNORECASE,
)
_PASSIVE_AUX_RE = re.compile(r"\b(?:was|were|is|are|been|be|being|got|get)\b", re.IGNORECASE)
_COMPETING_TRANSITIVE_OBJ_RE = re.compile(
    r"^(?:a|an|the|its|their|his|her|our|your|new|annual|quarterly|monthly|separate|joint|revised|preliminary|staff|special)\s+[a-z]+\b",
    re.IGNORECASE,
)


_TUPLE_POSSESSIVE_HEAD_RE = re.compile(
    r"^(?:['\u2019]s|['\u2019])\s+"
    r"(?!(?:(?:official|formal|full|final|public)\s+)?(?:release|publication|issuance|text)\b"
    r"(?!\s+(?:schedule|calendar|draft|summary|date|timing|tables?|annex|appendix|attachments?)))",
    re.IGNORECASE,
)
_REL_MEETING_CLAUSE_RE = re.compile(
    r"\b(?:meeting|meetings|session|sessions|gathering|gatherings|conference|conferences|"
    r"event|events|briefing|briefings|hearing|hearings)\s+"
    r"(?:where|in\s+which|at\s+which|during\s+which)\b[^,;:.!?()]*$",
    re.IGNORECASE,
)
_FED_AGENT_BY_RE = re.compile(
    r"\bby\s+(?:the\s+|a\s+|an\s+)?([a-z0-9](?:[a-z0-9\s.&'/\u2019(),-]|(?<=\d):(?=\d)){0,180})",
    re.IGNORECASE,
)
_FED_ORG_CORE_RE_STR = (
    r"(?:federal\s+reserve(?:\s+(?:board(?:\s+of\s+governors)?|system|bank\s+of\s+"
    r"(?:new\s+york|boston|philadelphia|cleveland|richmond|atlanta|chicago|"
    r"st\.?\s*louis|minneapolis|kansas\s+city|dallas|san\s+francisco)))?|"
    r"fed|fomc|federal\s+open\s+market\s+committee|open\s+market\s+committee|"
    r"board\s+of\s+governors(?:\s+of\s+the\s+federal\s+reserve(?:\s+system)?)?|"
    r"u\.?s\.?\s+central\s+bank)"
)
_FED_ROLE_NOUNS_RE_STR = r"(?:board|committee|governors|officials|members|policymakers|chair|vice\s+chair|staff|leadership)"
_FED_SAFE_ACTOR_TAIL_RE = re.compile(
    r"^(?:on\s+(?:mon(?:day)?|tue(?:sday)?|wed(?:nesday)?|thu(?:rsday)?|fri(?:day)?|sat(?:urday)?|sun(?:day)?|"
    r"jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|may|jun(?:e)?|jul(?:y)?|aug(?:ust)?|"
    r"sep(?:t(?:ember)?)?|oct(?:ober)?|nov(?:ember)?|dec(?:ember)?|schedule|time|that\s+day)\b|"
    r"in\s+(?:washington(?:\s+d\.?c\.?)?|an?\s+(?:(?:brief|official)\s+)?(?:statement|announcement|release)|advance)\b|"
    r"at\s+(?:noon|midnight|\d)|during\s+(?:the\s+(?:session|meeting|conference)|open\s+session)\b|"
    r"by\s+(?:unanimous|majority|consensus)\b|"
    r"(?:unanimously|formally|officially|publicly|today|yesterday|earlier|recently|separately)\b)",
    re.IGNORECASE,
)
_FED_EXACT_STANDALONE_ALLOW = frozenset(
    {"board", "committee", "governors", "officials", "members", "policymakers", "chair", "vice chair"}
)
_FED_CLOSED_ACTOR_ALLOW_RE = re.compile(
    r"^(?:"
    r"chair(?:\s+jerome)?\s+powell|fed\s+chair(?:\s+powell)?|"
    r"vice\s+chair(?:\s+(?:philip\s+)?jefferson|\s+barr)|"
    r"(?:federal\s+reserve\s+)?board\s+of\s+governors(?:\s+of\s+the\s+federal\s+reserve(?:\s+system)?)?"
    r"(?:\s*(?:['\u2019]s)?\s+"
    + _FED_ROLE_NOUNS_RE_STR
    + r")?|"
    + _FED_ORG_CORE_RE_STR
    + r"\s*(?:['\u2019]s)?\s+"
    + _FED_ROLE_NOUNS_RE_STR
    + r"|"
    + _FED_ORG_CORE_RE_STR
    + r"|"
    + _FED_ROLE_NOUNS_RE_STR
    + r"\s+(?:of|from|at)\s+(?:the\s+)?"
    + _FED_ORG_CORE_RE_STR
    + r"|"
    + _FED_ROLE_NOUNS_RE_STR
    + r"|"
    r"(?:unanimous|majority|consensus)(?:\s+(?:vote|decision|approval|consent|resolution|backing|support))?)"
    r"(?:\s+(?P<tail>.+))?$",
    re.IGNORECASE,
)
_FED_CLAUSE_LEFT_BOUND_RE = re.compile(
    r"(?:[;:]|"
    r"\b(?:while|whereas|although|though|as(?!\s+well\s+as\b)(?!\s+to\b)|since|after|before|when|that|saying|noting|reporting|reported|said|says|where)\b)",
    re.IGNORECASE,
)
_FED_FRONTED_INTRO_SUBORD_WORDS = frozenset(
    {"while", "whereas", "although", "though", "as", "since", "after", "before", "when", "where"}
)
_FED_FRONTED_PP_RE = re.compile(
    r"^(?:in|on|at|during|following|amid|despite|ahead\s+of|prior\s+to|after|before|until|since|by|"
    r"unlike|separate\s+from|separately\s+from|contrary\s+to|aside\s+from|instead\s+of|independent\s+of|without|notwithstanding)\b",
    re.IGNORECASE,
)
_FED_CO_ACTOR_CHUNK_RE = re.compile(
    r"^(?:together\s+with|as\s+well\s+as|along\s+with|alongside|jointly\s+with|in\s+conjunction\s+with|and|&)\b",
    re.IGNORECASE,
)
_FED_COMMA_CLAUSE_VERB_RE = re.compile(
    r"(?:"
    + _CLAUSE_FINITE_VERB_RE.pattern
    + r")|\b(?:held|kept|cut|hiked|raised|lowered|maintained|left|paused|voted|discussed|signaled|projected|forecast)\b",
    re.IGNORECASE,
)
_FED_CO_ACTOR_SPLIT_RE = re.compile(
    r"(?:\s*,\s*(?:together\s+with|along\s+with|as\s+well\s+as|alongside|jointly\s+with|"
    r"in\s+(?:coordination|conjunction|partnership|cooperation|collaboration|association|concert|tandem)\s+with|with)\s+|"
    r"(?:\s*,\s*)?\s*(?:\b(?:together\s+with|along\s+with|as\s+well\s+as|jointly\s+with|"
    r"in\s+(?:coordination|conjunction|partnership|cooperation|collaboration|association|concert|tandem)\s+with|"
    r"alongside|and/or|and|or)(?:\s+by)?\b|\s*&(?:\s+by)?)\s+|"
    r"\s+\b(?:with|by)\s+|"
    r",\s*(?:by\s+)?)",
    re.IGNORECASE,
)
_FED_CLAUSE_RIGHT_BOUND_RE = re.compile(
    r"(?:[;!?]|(?<!\d):|:(?!\d)|(?<!\b[A-Za-z])(?<!\bSt)(?<!\ba\.m)(?<!\bp\.m)\.(?=\s|$)|,?\s*\b(?:while|whereas|although|though|but|yet)\b|"
    r",\s*(?:and/or|and|or)\b(?=(?:(?!\bby\b|,\s*(?:and/or|and|or|but|while)\b|[.;:!?]).){0,80}\b(?:was|were|is|are|has|have|had|did|do|does|released|issued|announced|published|said|held|kept|cut|hiked|raised|lowered|voted|discussed|approved|rejected|denied)\b))",
    re.IGNORECASE,
)
_FED_TAIL_CO_ACTOR_RE = re.compile(
    r"\b(jointly\s+with|together\s+with|along\s+with|as\s+well\s+as|alongside|"
    r"in\s+(?:coordination|conjunction|partnership|cooperation|collaboration|association|concert|tandem)\s+with)\s+"
    r"(?:the\s+|a\s+|an\s+)?([a-z0-9][a-z0-9\s.&'/\u2019(),-]{0,180})",
    re.IGNORECASE,
)
_FED_WITH_CO_ACTOR_RE = re.compile(
    r"\bwith\s+(?:the\s+|a\s+|an\s+)?([a-z0-9][a-z0-9\s.&'/\u2019(),-]{0,160})",
    re.IGNORECASE,
)
_FED_PAREN_SPAN_RE = re.compile(r"\(([^()]{1,160})\)")
_FED_EXPLICIT_CO_ROLE_RE = re.compile(
    r"\b(?:(?:as\s+(?:a|an|the|its|their|our)\s+)?co-?(?:issuers?|authors?|publishers?|sponsors?|hosts?|releases?|signator(?:y|ies))|"
    r"co-?(?:issued|authored|published|sponsored|hosted|released))\b",
    re.IGNORECASE,
)
_FED_CO_ACTOR_TRAILING_CUT_RE = re.compile(
    r"\s+\b(?:was|were|is|are|has|have|had|released|issued|announced|published|updated|effective|dated|"
    r"after|following|before|prior\s+to|ahead\s+of|amid|despite|without|unlike|separate\s+from|"
    r"independent\s+of|because\s+of|due\s+to|in\s+light\s+of|"
    r"on\s+(?:mon|tue|wed|thu|fri|sat|sun|jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)\b|"
    r"at\s+\d|during\s+the\s+(?:meeting|session))\b",
    re.IGNORECASE,
)
_FED_AGENT_PART_VERB_STOP_RE = re.compile(
    r"^(?:was|were|is|are|has|have|had|published|issued|announced|released|posted|updated|approved|adopted|voted|passed|signed|made|held|recorded|followed|accompanied|effective|scheduled)\b",
    re.IGNORECASE,
)
_FED_COMPANION_DOC_START_RE = re.compile(
    r"^(?:(?:the|its|our|their|updated|revised|new|accompanying|quarterly|annual)\s+"
    r"(?:summary\s+of\s+economic\s+projections?|economic\s+projections?|projections?|sep|forecasts?|dot\s+plot|"
    r"appendi(?:x|ces)|tables?|charts?|materials?|guidance|remarks?|notes?|background)\b|"
    r"(?:summary\s+of\s+economic\s+projections?|economic\s+projections?|dot\s+plot|expected|scheduled)\b)",
    re.IGNORECASE,
)
_FED_COMPANION_DOC_ADJUNCT_RE = re.compile(
    r"^(?:the\s+)?(?:ecb|boj|boe|pboc|pbc|imf|bis|oecd|snb|rba|boc|mas|hkma|fed|fomc|"
    r"foreign|european|chinese|japanese|british|canadian)(?:['\u2019]s)?"
    r"(?:\s+(?:policy|economic|monetary|rate|inflation|market|quarterly|annual|updated|recent)){0,3}"
    r"\s+(?:remarks|commentary|comments|guidance|projections?|forecasts?|notes?|reports?|data|figures|estimates|summary|tables?|charts?|coverage|analysis|background)$",
    re.IGNORECASE,
)
_FED_COMPANION_BLOCK_WORDS_RE = re.compile(
    r"\b(?:officials?|policymakers?|governors?|members?|chair|in|at|from|with|by|during|after|before|joining|representing|as\s+co-?)\b",
    re.IGNORECASE,
)
_FED_SELF_SAFE_PHRASES_RE = re.compile(
    r"\b(?:federal\s+reserve\s+(?:board\s+of\s+governors|bank\s+of\s+(?:new\s+york|boston|philadelphia|cleveland|richmond|atlanta|chicago|st\.?\s*louis|minneapolis|kansas\s+city|dallas|san\s+francisco))|"
    r"board\s+of\s+governors(?:\s+of\s+the\s+federal\s+reserve(?:\s+system)?)?|"
    r"u\.?s\.?\s+central\s+bank)\b",
    re.IGNORECASE,
)
_FED_SELF_COMPANION_ATTR_TRAIL_RE = re.compile(
    r"\s+(?:from|by|of)\s+(?:the\s+)?" + _FED_ORG_CORE_RE_STR + r"$",
    re.IGNORECASE,
)
_FED_EXTERNAL_ORG_RE = re.compile(
    r"(?:\b(?:ecb|boj|boe|pboc|pbc|imf|bis|oecd|snb|rba|boc|rbi|rbnz|hkma|riksbank|norges|mas|"
    r"central\s+bank|reserve\s+bank|monetary\s+authority|bank\s+for\s+international\s+settlements|"
    r"european\s+central\s+bank|european\s+commission|international\s+monetary\s+fund|"
    r"world\s+bank|financial\s+stability\s+board|financial\s+conduct\s+authority|"
    r"ministry|department|treasury|white\s+house|senate|congress|parliament|government|regulator|commission|"
    r"association|institute|society|federation|chamber|alliance|coalition|foundation|club|alumni|"
    r"union|syndicate|guild|group|network|industry|corporation|corp\.?|inc\.?|llc|ltd\.?|"
    r"bank\s+(?:of|for))\b)",
    re.IGNORECASE,
)
_FED_ASIDE_STRIP_RE = re.compile(
    r",\s*(?:however|therefore|meanwhile|moreover|nonetheless|nevertheless|furthermore|"
    r"accordingly|additionally|though|indeed|too|also|today|then|reportedly|apparently|in\s+fact|"
    r"of\s+course|for\s+its\s+part|by\s+contrast|in\s+contrast)\s*(?:,|$)",
    re.IGNORECASE,
)
_FED_ACTIVE_INTRO_RE = re.compile(
    r"^(?:(?:today|tonight|yesterday|earlier|recently|meanwhile|however|therefore|moreover|"
    r"separately|also|officially|formally|publicly|just|now|already|jointly|instead)\s+|"
    r"on\s+(?:[a-z]+\.?\s+\d{1,2}(?:\s*,\s*\d{4})?|\d{4}-\d{2}-\d{2}|"
    r"mon(?:day)?|tue(?:sday)?|wed(?:nesday)?|thu(?:rsday)?|fri(?:day)?|sat(?:urday)?|sun(?:day)?)\s+|"
    r"at\s+(?:noon|midnight|midday|open|close|\d{1,2}(?::\d{2})?(?:\s*(?:a\.?m\.?|p\.?m\.?|et|est|edt|ct|cst|cdt|mt|mst|mdt|pt|pst|pdt|utc|gmt))?)\s+|"
    r"(?:by|before|after|during)\s+(?:noon|midnight|midday|the\s+(?:opening|closing)\s+bell|the\s+(?:open|close|bell)|market\s+(?:open|close)|cob|eod)\s+|"
    r"in\s+[a-z]+(?:\s+d\.?c\.?)?\s+)+",
    re.IGNORECASE,
)
_FED_ACTIVE_ADVERB_TRAIL_RE = re.compile(
    r"(?:\s+(?:officially|formally|publicly|just|now|already|today|tonight|yesterday|later|then|again|separately|jointly|however|though))+\s*$",
    re.IGNORECASE,
)
_FED_NON_AGENT_BY_PREFIX_RE = re.compile(
    r"^(?:"
    r"(?:(?:early|mid|late)[\s-]+)?(?:morning|afternoon|evening|night|today|tonight|yesterday|tomorrow|noon|midnight|midday|midmorning|midafternoon|cob|eod|close|end|dawn|dusk|sunset|sunrise|then|now)"
    r"(?:\s+(?:est|edt|cst|cdt|pst|pdt|utc|gmt|time|today|tomorrow|yesterday|this\s+\w+|on\s+\w+))?|"
    r"(?:the\s+)?(?:(?:opening|closing|market)\s+bell|market\s+(?:open|close)|open\s+of\s+(?:trading|business|market)|close\s+of\s+(?:trading|business|market)|bell|"
    r"(?:end|close|start|beginning|top|middle)\s+of\s+(?:the\s+)?(?:day|week|month|quarter|year|session|morning|afternoon|evening|trading))"
    r"(?:\s+(?:today|tomorrow|on\s+\w+))?|"
    r"(?:mon(?:day)?|tue(?:sday)?|wed(?:nesday)?|thu(?:rsday)?|fri(?:day)?|sat(?:urday)?|sun(?:day)?)"
    r"(?:\s+(?:morning|afternoon|evening|night|noon|midnight|close|open|(?:before|after|on)\s+\w+.*|\d.*))?|"
    r"(?:jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|may|jun(?:e)?|jul(?:y)?|aug(?:ust)?|sep(?:t(?:ember)?)?|oct(?:ober)?|nov(?:ember)?|dec(?:ember)?)"
    r"(?:\s+\d{1,2}(?:st|nd|rd|th)?(?:\s*,\s*\d{4})?)?|"
    r"(?:(?:a|an|by)\s+)?(?:unanimous|majority|consensus)(?:\s+(?:vote|decision|approval|consent|resolution|backing|support))?|"
    r"year[- ]?end|month[- ]?end|quarter[- ]?end|deadline|press\s+release|e-?mail|mail|post|phone|fax|vote|margin|decision|resolution|order|statute|law|rule|regulation|acclamation|"
    r"(?:\d{1,2}(?::\d{2})?\s*(?:(?:a\.?m\.?|p\.?m\.?)(?:\s+(?:et|est|edt|ct|cst|cdt|mt|mst|mdt|pt|pst|pdt|utc|gmt))?|et|est|edt|ct|cst|cdt|mt|mst|mdt|pt|pst|pdt|utc|gmt|hours?|hrs?)|\d{4}-\d{2}-\d{2}|"
    r"\d{1,2}(?:st|nd|rd|th)?\s+(?:jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)[a-z.]*|(?:19|20)\d{2})"
    r")$",
    re.IGNORECASE,
)
_FED_GENERIC_ROLE_HEAD_RE = re.compile(
    r"^(?:the\s+)?(?:policymakers|officials|members|chair|vice\s+chair|governors|board|committee)\b",
    re.IGNORECASE,
)
_FED_DISALLOWED_PREP_QUALIFIER_RE = re.compile(
    r"\b(?:from|of|at|representing)\s+(?!(?:the\s+)?(?:federal_reserve_self|federal\s+reserve|fed|fomc|board\s+of\s+governors|open\s+market\s+committee|federal\s+open\s+market\s+committee)\b)",
    re.IGNORECASE,
)
_FED_TIME_LIKE_INSTITUTION_WORDS_RE = re.compile(
    r"\b(?:authority|agency|council|commission|fund|system|bank|ministry|office|bureau|officials?|policymakers?|governors?|committee|board)\b",
    re.IGNORECASE,
)
_FED_ACTIVE_SUBJECT_ALLOW_RE = re.compile(
    r"^(?:the\s+)?(?:federal\s+reserve(?:\s+board(?:\s+of\s+governors)?|\s+bank\s+of\s+(?:new\s+york|boston|philadelphia|cleveland|richmond|atlanta|chicago|st\.?\s*louis|minneapolis|kansas\s+city|dallas|san\s+francisco)|\s+system)?|"
    r"fed|fomc|federal\s+open\s+market\s+committee|open\s+market\s+committee|"
    r"board\s+of\s+governors(?:\s+of\s+the\s+federal\s+reserve(?:\s+system)?)?|"
    r"u\.?s\.?\s+central\s+bank|chair(?:\s+jerome)?\s+powell|fed\s+chair|fed\s+officials|federal\s+reserve\s+(?:officials|policymakers))\b|"
    r"^(?:the\s+)?(?:board|committee|governors|officials|policymakers|chair|vice\s+chair)$",
    re.IGNORECASE,
)
_FED_SUBJECT_POSSESSIVE_FOREIGN_RE = re.compile(
    r"(?:['\u2019]s\b|\b(?:korea|korean|england|europe|european|ecb|boj|boe|pboc|pbc|imf|bis|oecd|snb|rba|boc|rbnz|hkma|mas|"
    r"china|chinese|japan|japanese|british|britain|uk|u\.?k\.?|swiss|switzerland|canada|canadian|australian|australia|"
    r"indian|india|singapore|germany|german|france|french|italy|italian|spain|spanish|hong\s+kong|taiwan|new\s+zealand|"
    r"mexico|mexican|brazil|brazilian|norway|norges|sweden|riksbank|international\s+settlements|foreign|"
    r"lagarde|ueda|bailey|macklem|schlegel|bullock|kuroda|draghi|carney|"
    r"senate|congress|white\s+house|treasury|advisory|editorial)\b)",
    re.IGNORECASE,
)
_FED_JOINT_MARKER_RE = re.compile(
    r"\b(?:joint|jointly|co-?(?:issued|released|authored|published|hosted|sponsored))\b",
    re.IGNORECASE,
)
_FED_MULTI_ORG_CONJ_RE = re.compile(
    r"\b(?:federal\s+reserve|fed|fomc)\b[^.;:!?]{0,48}(?:\b(?:and/or|and)\b|&)\s+([^.;:!?]{2,80})",
    re.IGNORECASE,
)


def _is_contextual_distinction(text: str) -> bool:
    t = " ".join(text.split()).strip(" \"'“‘”’.,;:!?()")
    if not t:
        return False
    if _FED_EXPLICIT_CO_ROLE_RE.search(t):
        return False
    return bool(_FED_CONTEXTUAL_DISTINCTION_RE.search(t))


def _contains_non_fed_institution(text: str) -> bool:
    unmasked_ctx = _FED_CONTEXT_CLAUSE_MASK_RE.sub(" ", text)
    masked = _FED_SELF_SAFE_PHRASES_RE.sub(" federal_reserve_self ", unmasked_ctx)
    if _FED_EXTERNAL_ORG_RE.search(masked):
        return True
    if _FED_SUBJECT_POSSESSIVE_FOREIGN_RE.search(masked):
        if not re.match(r"^(?:the\s+)?(?:federal\s+reserve|fed|fomc)(?:['\u2019]s|\s|$)", masked.strip(), re.IGNORECASE):
            return True
        tail = re.sub(r"^(?:the\s+)?(?:federal\s+reserve|fed|fomc)(?:['\u2019]s\b|\s+)", "", masked.strip(), flags=re.IGNORECASE)
        if _FED_SUBJECT_POSSESSIVE_FOREIGN_RE.search(tail):
            return True
    return False


def _has_disallowed_fed_prep_suffix(ag_text: str) -> bool:
    masked = _FED_SELF_SAFE_PHRASES_RE.sub(" federal_reserve_self ", ag_text)
    if _FED_GENERIC_ROLE_HEAD_RE.match(masked) and _FED_DISALLOWED_PREP_QUALIFIER_RE.search(masked):
        return True
    if re.match(r"^(?:the\s+)?(?:federal\s+reserve|fed|fomc)\b", masked, re.IGNORECASE):
        if re.search(r"\b(?:from|of|at)\s+", masked, re.IGNORECASE) and _contains_non_fed_institution(ag_text):
            return True
    return False


def _is_non_agent_time_token(text: str) -> bool:
    cleaned = " ".join(text.split()).strip(" \"'“‘”’.,;:!?()")
    if not cleaned:
        return False
    if not _FED_NON_AGENT_BY_PREFIX_RE.match(cleaned):
        return False
    if _contains_non_fed_institution(cleaned) or _FED_TIME_LIKE_INSTITUTION_WORDS_RE.search(cleaned):
        return False
    return True


def _is_benign_companion_doc(p_clean: str) -> bool:
    stripped_attr = _FED_SELF_COMPANION_ATTR_TRAIL_RE.sub("", p_clean.strip()).strip()
    if _FED_COMPANION_BLOCK_WORDS_RE.search(stripped_attr):
        return False
    if (not _contains_non_fed_institution(stripped_attr)) and _FED_COMPANION_DOC_START_RE.match(stripped_attr):
        return True
    return bool(_FED_COMPANION_DOC_ADJUNCT_RE.match(stripped_attr)) and not bool(
        re.search(r"\b(?:bank|authority|ministry|treasury|senate|congress|government)\b", stripped_attr, re.IGNORECASE)
    )


def _split_normalized_co_actors(raw: str) -> list[str]:
    norm = re.sub(r"\s*[()]\s*", ", ", raw.strip())
    return [p for p in _FED_CO_ACTOR_SPLIT_RE.split(norm) if p.strip()]


def _is_single_fed_actor_token(part: str) -> bool:
    clean_ctx = _FED_CONTEXT_CLAUSE_MASK_RE.sub(" ", part)
    ag = " ".join(clean_ctx.lower().split()).strip(" \"'“‘”’.,;:!?()")
    if not ag:
        return True
    ag_no_det = re.sub(r"^(?:the|a|an)\s+", "", ag)
    if _contains_non_fed_institution(ag_no_det):
        return False
    if _has_disallowed_fed_prep_suffix(ag_no_det):
        return False
    m_closed = _FED_CLOSED_ACTOR_ALLOW_RE.match(ag_no_det)
    if m_closed is None:
        return False
    tail = (m_closed.group("tail") or "").strip()
    if not tail:
        return True
    return bool(_FED_SAFE_ACTOR_TAIL_RE.match(tail))


def _is_allowed_fed_agent(raw_agent: str) -> bool:
    parts = _split_normalized_co_actors(raw_agent)
    if not parts:
        return False
    clean_parts: list[str] = []
    for idx, p in enumerate(parts):
        sp = " ".join(p.split()).strip(" \"'“‘”’.,;:!?()")
        if not sp:
            continue
        if idx > 0 and (_FED_AGENT_PART_VERB_STOP_RE.match(sp) or re.fullmatch(r"(?:19|20)\d{2}", sp)):
            break
        clean_parts.append(sp)
    if not clean_parts:
        return False

    def _ok_agent_or_companion(cp: str, *, allow_ctx: bool = False) -> bool:
        if _is_single_fed_actor_token(cp):
            return True
        if allow_ctx and (_is_contextual_distinction(cp) or _is_non_agent_time_token(cp)):
            return True
        cp_no_det = re.sub(r"^(?:the|a|an)\s+", "", cp, flags=re.IGNORECASE)
        return (not _contains_non_fed_institution(cp_no_det)) and _is_benign_companion_doc(cp_no_det)

    if _is_non_agent_time_token(clean_parts[0]) and all(
        _is_non_agent_time_token(cp) or _ok_agent_or_companion(cp, allow_ctx=True) for cp in clean_parts
    ):
        return True
    return _ok_agent_or_companion(clean_parts[0], allow_ctx=False) and all(
        _ok_agent_or_companion(part, allow_ctx=True) for part in clean_parts[1:]
    )


def _tail_co_actor_has_non_fed(rel_phrase: str, raw_actors: str, *, clause_has_joint: bool = False) -> bool:
    cut = _FED_CO_ACTOR_TRAILING_CUT_RE.search(raw_actors)
    trimmed = raw_actors[: cut.start()] if cut is not None else raw_actors
    has_co_role = bool(_FED_EXPLICIT_CO_ROLE_RE.search(trimmed))
    cleaned_body = _FED_EXPLICIT_CO_ROLE_RE.sub(" ", trimmed)
    parts = _split_normalized_co_actors(cleaned_body)
    if not parts:
        return False
    rel_low = " ".join(rel_phrase.lower().split())
    is_strict_coord = rel_low in {
        "jointly with",
        "in coordination with",
        "in conjunction with",
        "in partnership with",
        "in cooperation with",
        "in collaboration with",
        "in association with",
        "in concert with",
        "in tandem with",
    }
    is_explicit_co_join = rel_low in {"together with", "along with", "alongside"}
    for part in parts:
        p_clean = " ".join(part.split()).strip(" \"'“‘”’.,;:!?()")
        if not p_clean:
            continue
        p_entity = re.sub(
            r"\s+(?:press\s+releases?|releases?|statements?|announcements?|briefings?|conferences?)$",
            "",
            p_clean,
            flags=re.IGNORECASE,
        ).strip()
        if _is_single_fed_actor_token(p_entity) or _is_single_fed_actor_token(p_clean):
            continue
        if (not is_strict_coord) and (not has_co_role) and _is_non_agent_time_token(p_clean):
            continue
        if (not is_strict_coord) and (not has_co_role) and (not clause_has_joint) and (
            _is_benign_companion_doc(p_clean) or _is_contextual_distinction(p_clean)
        ):
            continue
        if (not is_strict_coord) and (not has_co_role) and (not clause_has_joint) and _FED_BENIGN_CONTEXT_NOUN_RE.match(p_clean) and (not _contains_non_fed_institution(p_clean)):
            continue
        has_foreign = _contains_non_fed_institution(p_clean)
        if is_strict_coord or has_co_role or clause_has_joint or is_explicit_co_join or has_foreign:
            return True
    return False


def _with_clause_has_non_fed_actor(raw_after_with: str, *, clause_has_joint: bool = False) -> bool:
    cut = _FED_CO_ACTOR_TRAILING_CUT_RE.search(raw_after_with)
    trimmed = raw_after_with[: cut.start()] if cut is not None else raw_after_with
    has_co_role = bool(_FED_EXPLICIT_CO_ROLE_RE.search(trimmed))
    cleaned_body = _FED_EXPLICIT_CO_ROLE_RE.sub(" ", trimmed)
    parts = _split_normalized_co_actors(cleaned_body)
    if not parts:
        return False
    for part in parts:
        p_clean = " ".join(part.split()).strip(" \"'“‘”’.,;:!?()")
        if not p_clean:
            continue
        p_entity = re.sub(
            r"\s+(?:press\s+releases?|releases?|statements?|announcements?|briefings?|conferences?)$",
            "",
            p_clean,
            flags=re.IGNORECASE,
        ).strip()
        if _is_single_fed_actor_token(p_entity) or _is_single_fed_actor_token(p_clean) or _is_non_agent_time_token(p_clean):
            continue
        if (not has_co_role) and (not clause_has_joint) and (
            _is_benign_companion_doc(p_clean) or _is_contextual_distinction(p_clean)
        ):
            continue
        if has_co_role or clause_has_joint or _contains_non_fed_institution(p_clean):
            return True
    return False


def _paren_span_has_non_fed_actor(inner: str) -> bool:
    txt = " ".join(inner.split()).strip(" \"'“‘”’.,;:!?")
    if not txt or re.fullmatch(r"[^a-zA-Z]+", txt):
        return False
    has_co_role = bool(_FED_EXPLICIT_CO_ROLE_RE.search(txt))
    co_pref = re.match(
        r"^(?:and/or|and|or|plus|with|jointly\s+with|together\s+with|along\s+with|as\s+well\s+as|"
        r"in\s+(?:coordination|conjunction|partnership|cooperation|collaboration|association|concert|tandem)\s+with)\s+",
        txt,
        re.IGNORECASE,
    )
    if (not co_pref) and (not has_co_role) and (not _contains_non_fed_institution(txt)):
        return False
    stripped_body = _FED_EXPLICIT_CO_ROLE_RE.sub(" ", txt[co_pref.end() :] if co_pref else txt)
    parts = _split_normalized_co_actors(stripped_body)
    for part in parts:
        p_clean = " ".join(part.split()).strip(" \"'“‘”’.,;:!?")
        if not p_clean:
            continue
        if _is_single_fed_actor_token(p_clean) or _is_non_agent_time_token(p_clean):
            continue
        if (not has_co_role) and (_is_benign_companion_doc(p_clean) or _is_contextual_distinction(p_clean)):
            continue
        if co_pref or has_co_role or _contains_non_fed_institution(p_clean):
            return True
    return False


def _is_allowed_fed_active_subject(raw_subj: str) -> bool:
    s_no_aside = _FED_ASIDE_STRIP_RE.sub(" ", raw_subj)
    s_clean = " ".join(s_no_aside.split()).strip(" \"'“‘”’,")
    if not s_clean:
        return True
    s_clean = _FED_ACTIVE_INTRO_RE.sub("", s_clean).strip()
    s_clean = _FED_ACTIVE_ADVERB_TRAIL_RE.sub("", s_clean).strip(" ,")
    if not s_clean:
        return True
    parts = _split_normalized_co_actors(s_clean)
    if not parts:
        return True
    for idx, part in enumerate(parts):
        p_clean = part.strip(" \"'“‘”’.,()")
        if not p_clean:
            continue
        if idx > 0 and _is_contextual_distinction(p_clean):
            continue
        if _contains_non_fed_institution(p_clean) or _has_disallowed_fed_prep_suffix(p_clean):
            return False
        if not _is_single_fed_actor_token(p_clean):
            return False
    return True


def _extract_local_active_subject(s_left_clean: str) -> str:
    """Walk backward from active verb, splitting on hard breaks and commas terminating finite-verb or fronted intro clauses."""
    hard_matches = list(_FED_CLAUSE_LEFT_BOUND_RE.finditer(s_left_clean))
    seg = s_left_clean[hard_matches[-1].end() :] if hard_matches else s_left_clean
    if "," not in seg:
        return seg
    comma_chunks = seg.split(",")
    had_fronted_subord = bool(
        hard_matches and hard_matches[-1].group(0).strip().lower() in _FED_FRONTED_INTRO_SUBORD_WORDS
    )
    has_fronted_pp = (not hard_matches) and bool(_FED_FRONTED_PP_RE.match(comma_chunks[0].lstrip()))
    if (had_fronted_subord or has_fronted_pp) and len(comma_chunks) >= 2:
        start_idx = 1
        if (
            start_idx + 1 < len(comma_chunks)
            and re.fullmatch(r"(?:19|20)\d{2}", comma_chunks[start_idx].strip())
            and re.search(
                r"\b(?:jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)[a-z.]*\s+\d{1,2}\s*$",
                comma_chunks[0].strip(),
                re.IGNORECASE,
            )
        ):
            start_idx += 1
        for _ in range(2):
            if start_idx + 1 >= len(comma_chunks):
                break
            cur_chk = comma_chunks[start_idx].lstrip()
            if _FED_CO_ACTOR_CHUNK_RE.match(cur_chk):
                break
            if _FED_FRONTED_PP_RE.match(cur_chk) or _FED_ACTIVE_INTRO_RE.match(cur_chk) or cur_chk.lower() in {"d.c.", "dc"}:
                start_idx += 1
                continue
            break
        if start_idx < len(comma_chunks):
            next_chunk = comma_chunks[start_idx].lstrip()
            if not _FED_CO_ACTOR_CHUNK_RE.match(next_chunk):
                remainder = ",".join(comma_chunks[start_idx:]).lstrip()
                remainder = re.sub(r"^(?:and|but|yet|so)\s+", "", remainder, flags=re.IGNORECASE)
                if remainder.strip():
                    seg = remainder
                    comma_chunks = seg.split(",")
    if "," not in seg:
        return seg
    for i in range(len(comma_chunks) - 1, 0, -1):
        before_comma = ",".join(comma_chunks[:i])
        if _FED_COMMA_CLAUSE_VERB_RE.search(before_comma):
            tail = ",".join(comma_chunks[i:]).lstrip()
            tail = re.sub(r"^(?:and|but|yet|so)\s+", "", tail, flags=re.IGNORECASE)
            if tail.strip():
                return tail
    return seg


def _bound_pair_has_non_fed_actor(s_occ: str, t_s: int, t_e: int, c_s: int, c_e: int) -> bool:
    s_left_clean = _FED_ASIDE_STRIP_RE.sub(" ", s_occ[:c_s])
    raw_clause_matches = list(_FED_CLAUSE_LEFT_BOUND_RE.finditer(s_occ, 0, c_s))
    clause_start = raw_clause_matches[-1].end() if raw_clause_matches else 0
    m_right = _FED_CLAUSE_RIGHT_BOUND_RE.search(s_occ, max(c_e, t_e))
    clause_end = m_right.start() if m_right is not None else len(s_occ)
    tail_win = s_occ[c_e:clause_end]
    clause_win = s_occ[clause_start:clause_end]
    for m_by in _FED_AGENT_BY_RE.finditer(tail_win):
        if not _is_allowed_fed_agent(m_by.group(1)):
            return True
    clause_has_joint = bool(_FED_JOINT_MARKER_RE.search(clause_win))
    for m_co in _FED_TAIL_CO_ACTOR_RE.finditer(clause_win):
        if _tail_co_actor_has_non_fed(m_co.group(1), m_co.group(2), clause_has_joint=clause_has_joint):
            return True
    for m_with in _FED_WITH_CO_ACTOR_RE.finditer(clause_win):
        if _with_clause_has_non_fed_actor(m_with.group(1), clause_has_joint=clause_has_joint):
            return True
    for m_par in _FED_PAREN_SPAN_RE.finditer(clause_win):
        if _paren_span_has_non_fed_actor(m_par.group(1)):
            return True
    if clause_has_joint and _contains_non_fed_institution(clause_win):
        return True
    for m_conj in _FED_MULTI_ORG_CONJ_RE.finditer(clause_win):
        rhs = " ".join(m_conj.group(1).split()).strip(" .,:;!?")
        if _FED_TRANSITIVE_CONTEXT_VERB_RE.match(rhs) or _is_contextual_distinction(rhs):
            continue
        rhs_entity = re.sub(
            r"\s+(?:press\s+releases?|releases?|statements?|announcements?|briefings?|conferences?)$",
            "",
            rhs,
            flags=re.IGNORECASE,
        ).strip()
        if _contains_non_fed_institution(rhs) and not _is_benign_companion_doc(rhs):
            return True
        if (
            clause_has_joint
            and rhs_entity
            and (not _FED_AGENT_PART_VERB_STOP_RE.match(rhs_entity))
            and (not _is_single_fed_actor_token(rhs_entity))
            and (not _is_non_agent_time_token(rhs_entity))
            and (not _is_benign_companion_doc(rhs))
        ):
            return True
    if c_e <= t_s:
        pre_short = s_occ[max(clause_start, c_s - 24) : c_s]
        if _PASSIVE_AUX_RE.search(pre_short):
            return False
        local_subj = _extract_local_active_subject(s_left_clean)
        if not _is_allowed_fed_active_subject(local_subj):
            return True
    else:
        between = s_occ[t_e:c_s]
        if not _PASSIVE_AUX_RE.search(between):
            bet_clean = _FED_ACTIVE_ADVERB_TRAIL_RE.sub("", " ".join(between.split())).strip(" ,")
            if bet_clean and not _is_allowed_fed_active_subject(bet_clean):
                return True
    return False


def _valid_issues_verb_matches(text: str) -> list[re.Match[str]]:
    out: list[re.Match[str]] = []
    last_delim_end = 0
    scan_at = 0
    scan_finite_from = 0
    hit_finite_at = -1
    delim_chars = frozenset(",;:。!?")
    for m in _ISSUES_WORD_RE.finditer(text):
        pos = m.start()
        end = m.end()
        while scan_at < pos:
            if text[scan_at] in delim_chars:
                last_delim_end = scan_at + 1
            scan_at += 1
        if scan_finite_from < last_delim_end:
            scan_finite_from = last_delim_end
        after = text[end : end + 64]
        if not _ISSUES_VALID_OBJ_RE.match(after):
            continue
        if _ISSUES_REL_VERB_RE.search(after):
            continue
        if _ISSUES_BAD_PREV_RE.search(text[max(last_delim_end, pos - 64) : pos]):
            continue
        if hit_finite_at >= last_delim_end:
            continue
        mv = _ISSUES_PRIOR_FINITE_RE.search(text[scan_finite_from:pos])
        if mv is not None:
            hit_finite_at = scan_finite_from + mv.start()
            scan_finite_from += mv.end()
            continue
        scan_finite_from = pos
        out.append(m)
    return out


def _between_tokens_are_direct_premodifiers(between: str) -> bool:
    if len(between) > 48 or re.search(r"[,;:.!?()（）【】\[\]]", between):
        return False
    toks = between.split()
    if len(toks) > 4:
        return False
    for raw_t in toks:
        w = raw_t.lower().strip("'’\"")
        if w in _DIRECT_TUPLE_PREMODIFIERS or re.fullmatch(r"(?:19|20)\d{2}", w):
            continue
        return False
    return True


def _tuple_has_nominal_prep_head(s_occ: str, t_start: int, t_end: int) -> bool:
    pre_ctx = s_occ[max(0, t_start - 96) : t_start]
    if _REL_MEETING_CLAUSE_RE.search(pre_ctx):
        return True
    pre_t = s_occ[max(0, t_start - 48) : t_start]
    if _PRE_TUPLE_PARTICIPLE_RE.search(pre_t):
        return True
    m_prep = _PRE_TUPLE_PREPOSITION_ONLY_RE.search(pre_t)
    if m_prep is not None and m_prep.group(1).lower() not in _TUPLE_ALLOWED_BEFORE_OF:
        return True
    post_t = s_occ[t_end : t_end + 48].lstrip()
    if post_t and (_TUPLE_POSSESSIVE_HEAD_RE.match(post_t) or _TUPLE_POST_NOUN_ADJUNCT_RE.match(post_t)):
        return True
    return False


def _first_bound_tuple_offset(
    s_occ: str,
    tuple_re: re.Pattern[str],
    *,
    require_fed_actor: bool = False,
) -> int | None:
    """Return earliest tuple match start bound to a pub cue in strict O(n) via two-pointer windowing."""
    t_matches = list(tuple_re.finditer(s_occ))
    if not t_matches:
        return None
    c_matches = sorted(
        list(_TUPLE_PUBLICATION_CUE_RE.finditer(s_occ)) + _valid_issues_verb_matches(s_occ),
        key=lambda m: (m.start(), m.end()),
    )
    if not c_matches:
        return None
    ci = 0
    num_c = len(c_matches)
    for m_t in t_matches:
        t_s, t_e = m_t.start(), m_t.end()
        if _tuple_has_nominal_prep_head(s_occ, t_s, t_e):
            continue
        while ci < num_c and c_matches[ci].end() < t_s - 64:
            ci += 1
        checked = 0
        k = ci
        while k < num_c and c_matches[k].start() <= t_e + 96 and checked < 8:
            m_c = c_matches[k]
            k += 1
            c_s, c_e = m_c.start(), m_c.end()
            if max(t_s, c_s) < min(t_e, c_e):
                if (not require_fed_actor) or not _bound_pair_has_non_fed_actor(s_occ, t_s, t_e, c_s, c_e):
                    return t_s
                continue
            checked += 1
            if c_e <= t_s:
                if _between_tokens_are_direct_premodifiers(s_occ[c_e:t_s]):
                    if (not require_fed_actor) or not _bound_pair_has_non_fed_actor(s_occ, t_s, t_e, c_s, c_e):
                        return t_s
            else:
                between = s_occ[t_e:c_s]
                if len(between.split()) > 8 or _POST_TUPLE_SUBJECT_BREAK_RE.search(between):
                    continue
                if _POST_TUPLE_PRENOMINAL_DET_RE.search(between):
                    continue
                after_c = s_occ[c_e : c_e + 48].lstrip()
                if _POST_TUPLE_ADJ_NOUN_RE.match(after_c):
                    continue
                if not _PASSIVE_AUX_RE.search(between):
                    if _COMPETING_TRANSITIVE_OBJ_RE.search(after_c):
                        continue
                if (not require_fed_actor) or not _bound_pair_has_non_fed_actor(s_occ, t_s, t_e, c_s, c_e):
                    return t_s
    return None


def _tuple_bound_to_pub_cue(s_occ: str, tuple_re: re.Pattern[str]) -> bool:
    return _first_bound_tuple_offset(s_occ, tuple_re) is not None


def _fed_candidate_tuple_patterns(clean_text: str) -> list[tuple[str, re.Pattern[str]]]:
    patterns: list[tuple[str, re.Pattern[str]]] = []
    if _FOMC_STATEMENT_RE.search(clean_text):
        patterns.append(("statement", _FOMC_STATEMENT_RE))
    if _FOMC_MINUTES_RE.search(clean_text):
        patterns.append(("minutes", _FOMC_MINUTES_RE))
    return patterns


def _matching_official_4tuple_clauses(source_id: str, clean_text: str) -> tuple[bool, list[str], str | None]:
    if source_id == "fed_press":
        cand_patterns = _fed_candidate_tuple_patterns(clean_text)
    elif source_id == "nvidia_ir":
        cand_patterns = [("nvidia", _NVIDIA_EARNINGS_RE)] if _NVIDIA_EARNINGS_RE.search(clean_text) else []
    else:
        cand_patterns = []
    if not cand_patterns:
        return False, [], None
    clause_flags = _split_outside_parens_with_flags(clean_text, "。！？!?；;", split_dots=True) or [
        (clean_text, clean_text.rstrip().endswith(("?", "？")))
    ]
    clause_eval = _iter_non_refuted_clauses(clause_flags, tuple_only=True)
    best_match: tuple[tuple[int, int], str, list[str]] | None = None
    req_fed = source_id == "fed_press"
    for kind, tuple_re in cand_patterns:
        matched_clauses: list[str] = []
        earliest_pos: tuple[int, int] | None = None
        for c_idx, s_txt, _, realized in clause_eval:
            if not realized:
                continue
            s_occ, _ = _strip_question_parens(s_txt)
            bound_off = _first_bound_tuple_offset(s_occ, tuple_re, require_fed_actor=req_fed)
            if bound_off is not None:
                matched_clauses.append(s_occ)
                if earliest_pos is None:
                    earliest_pos = (c_idx, bound_off)
        if matched_clauses and earliest_pos is not None:
            if best_match is None or earliest_pos < best_match[0]:
                best_match = (earliest_pos, kind, matched_clauses)
    if best_match is not None:
        return True, best_match[2], best_match[1]
    return True, [], cand_patterns[0][0]


def _check_official_4tuple_occurrence(source_id: str, clean_text: str) -> tuple[bool, bool]:
    """Return (matched_known_4tuple, same_declarative_sentence_has_occurrence) to block cue borrowing."""
    matched_4t, matched_clauses, _ = _matching_official_4tuple_clauses(source_id, clean_text)
    return matched_4t, bool(matched_clauses)


_MONTH_ABBREV_TO_FULL: dict[str, str] = {
    "jan": "January",
    "feb": "February",
    "mar": "March",
    "apr": "April",
    "jun": "June",
    "jul": "July",
    "aug": "August",
    "sep": "September",
    "sept": "September",
    "oct": "October",
    "nov": "November",
    "dec": "December",
}
_MONTH_ABBREV_BEFORE_DAY_RE = re.compile(
    r"\b(Jan|Feb|Mar|Apr|Jun|Jul|Aug|Sept|Sep|Oct|Nov|Dec)\.?(?=\s+\d{1,2}\b)",
    re.IGNORECASE,
)
_MONTH_ABBREV_AFTER_DAY_RE = re.compile(
    r"\b(\d{1,2}\s+)(Jan|Feb|Mar|Apr|Jun|Jul|Aug|Sept|Sep|Oct|Nov|Dec)\.?(?=\b|\s+\d{4}|\s*,\s*\d{4})",
    re.IGNORECASE,
)


def _expand_abbrev_months_for_timing(text: str) -> str:
    def _repl_before(m: re.Match[str]) -> str:
        return _MONTH_ABBREV_TO_FULL.get(m.group(1).lower(), m.group(0))

    def _repl_after(m: re.Match[str]) -> str:
        return m.group(1) + _MONTH_ABBREV_TO_FULL.get(m.group(2).lower(), m.group(2))

    return _MONTH_ABBREV_AFTER_DAY_RE.sub(_repl_after, _MONTH_ABBREV_BEFORE_DAY_RE.sub(_repl_before, text))


def _extract_official_timing_fields(
    source_id: str,
    title: str,
    published_at: str,
) -> tuple[str | None, str | None, str | None, str | None]:
    """Extract timing from official headline first; only fall back to pub_day when non-future & no date cue exists."""
    tz_name = DEFAULT_SOURCE_TIMEZONES.get(source_id) or "Asia/Shanghai"
    pub_iso = normalize_utc_key(published_at)
    clean_text = strip_stock_codes_for_sector_aggregation(title) if source_id == "cninfo_disclosure" else title
    sent_flags_clean = _split_sentences_with_flags(clean_text) or [(clean_text, clean_text.rstrip().endswith(("?", "？")))]
    has_question = False
    realized_sents: list[str] = []
    for _, s_txt, is_q, realized in _iter_non_refuted_clauses(sent_flags_clean, tuple_only=False):
        s_occ, had_q_paren = _strip_question_parens(s_txt)
        if had_q_paren or _is_question_sentence(s_txt, is_q):
            has_question = True
        if realized:
            realized_sents.append(s_occ)
    has_valid_decl_occ = bool(realized_sents)
    matched_4t, tuple_clauses, _ = _matching_official_4tuple_clauses(source_id, clean_text)
    tuple_decl_occ = bool(tuple_clauses)
    effective_decl_occ = tuple_decl_occ if matched_4t else has_valid_decl_occ

    base_timing_text = clean_text
    if matched_4t and tuple_clauses:
        base_timing_text = " ".join(tuple_clauses)
    elif (not matched_4t) and 0 < len(realized_sents) < len(sent_flags_clean):
        base_timing_text = " ".join(realized_sents)
    timing_text = _SUPERSEDED_REF_CLAUSE_RE.sub(" ", base_timing_text)
    if effective_decl_occ:
        timing_text = _CONTEXT_SESSION_PREDATED_RE.sub(" ", timing_text)
        timing_text = _CONTEXT_SESSION_DATE_RE.sub(" ", timing_text)
        timing_text = _CONTEXT_COORDINATED_SESSION_CLAUSE_RE.sub(" ", timing_text)
    timing = extract_event_timing(
        _expand_abbrev_months_for_timing(timing_text),
        published_at=pub_iso,
        source_timezone=tz_name,
    )
    if timing.date_precision != "unresolved" or timing.ambiguity_reason == "multiple_explicit_dates":
        return (
            timing.raw_time_span,
            timing.event_date,
            timing.event_date_end,
            timing.date_precision,
        )
    has_block_cue = (
        bool(_FUTURE_PUBLICATION_BLOCK_RE.search(clean_text))
        or _matches_per_sentence(_HYPOTHETICAL_OR_IRREALIS_RE, clean_text, _sent_flags=sent_flags_clean)
        or _matches_per_sentence(_NON_PUBLIC_INTERNAL_RE, clean_text, _sent_flags=sent_flags_clean)
        or _matches_per_sentence(_FUTURE_SCHEDULE_RE, clean_text, _sent_flags=sent_flags_clean)
        or _matches_per_sentence(_NEGATED_OCC_RE, _strip_benign_neg_context(clean_text))
        or has_question
        or (matched_4t and not tuple_decl_occ)
    )
    if (has_block_cue and not effective_decl_occ) or _EXPLICIT_UNRESOLVED_TEMPORAL_RE.search(timing_text):
        return (
            timing.raw_time_span,
            None,
            None,
            timing.date_precision,
        )
    pub_day = pub_iso[:10]
    return pub_day, pub_day, None, "exact_day"


def _extract_official_4tuple(
    source_id: str,
    title: str,
    published_at: str,
) -> tuple[str | None, str | None, str | None, str | None]:
    """Deterministically extract unambiguous 4-tuples for FOMC and NVIDIA earnings releases."""
    pub_iso = normalize_utc_key(published_at)
    if source_id == "fed_press":
        _, _, matched_kind = _matching_official_4tuple_clauses(source_id, title)
        if matched_kind == "statement":
            return ("FOMC", "issue_statement", "federal_funds_rate", pub_iso[:7])
        if matched_kind == "minutes":
            return ("FOMC", "release_minutes", "monetary_policy", pub_iso[:7])
    elif source_id == "nvidia_ir":
        m = _NVIDIA_EARNINGS_RE.search(title)
        if m is not None:
            q_num = _ORDINAL_Q_MAP.get(m.group(1).lower())
            fy = m.group(2)
            if q_num is not None:
                return ("NVIDIA", "announce_financial_results", "earnings", f"FY{fy}Q{q_num}")
    return (None, None, None, None)


def parse_official_source_body(
    source_id: str,
    body: bytes,
    *,
    received_at: str,
    run_id: str,
    record_kind: str = "formal",
    taxonomy: V2Taxonomy | None = None,
) -> tuple[str, list[dict[str, Any]]]:
    """Parse one fetched Tier A official source body without fetching PDFs or touching sec_edgar."""
    if source_id == "sec_edgar":
        raise Invalid("sec_edgar_permanently_forbidden")
    if source_id not in OFFICIAL_EVENT_SOURCES:
        raise Invalid(f"unsupported_official_source:{source_id}")
    tax = taxonomy if taxonomy is not None else load_v2_taxonomy()
    rec_utc = normalize_utc_key(received_at)
    lic = OFFICIAL_SOURCE_LICENSES[source_id]
    out_events: list[dict[str, Any]] = []

    if source_id == "cninfo_disclosure":
        diag, items = news.parse_cninfo_announcements(body, retrieved_at=rec_utc, run_mode="live_observation")
        if diag.status != "parsed":
            return diag.status, []
        for item in items:
            raw_span, ev_date, ev_end, dprec = _extract_official_timing_fields(
                "cninfo_disclosure", item.title, item.published_at
            )
            cn_entity = extract_cninfo_entity_name(item.title)
            cn_impact = classify_cninfo_impact_level(item.title)
            ev = normalize_to_v3_event(
                source_id="cninfo_disclosure",
                source_tier="tier_a_official",
                source_license=lic,
                locator=item.item_url,
                title=item.title,
                summary=item.title,
                published_at=item.published_at,
                received_at=rec_utc,
                run_id=run_id,
                subject=cn_entity,
                raw_time_span=raw_span,
                event_date=ev_date,
                event_date_end=ev_end,
                date_precision=dprec,
                impact_level=cn_impact,
                record_kind=record_kind,
                taxonomy=tax,
            )
            if ev is not None:
                out_events.append(ev)
        return "parsed", out_events

    if source_id == "nvidia_ir":
        rows, _, failure = daily_live._nvidia_items(body, rec_utc)
        if failure:
            return failure, []
        for row in rows:
            raw_span, ev_date, ev_end, dprec = _extract_official_timing_fields(
                "nvidia_ir", row["title"], row["published_at"]
            )
            subj, act, obj, rep = _extract_official_4tuple("nvidia_ir", row["title"], row["published_at"])
            ev = normalize_to_v3_event(
                source_id="nvidia_ir",
                source_tier="tier_a_official",
                source_license=lic,
                locator=row["item_url"],
                title=row["title"],
                summary=row["title"],
                published_at=row["published_at"],
                received_at=rec_utc,
                run_id=run_id,
                subject=subj,
                action=act,
                object_name=obj,
                report_period=rep,
                raw_time_span=raw_span,
                event_date=ev_date,
                event_date_end=ev_end,
                date_precision=dprec,
                impact_sectors=("SW_ELECTRONICS", "SW_COMPUTER"),
                impact_level="medium",
                record_kind=record_kind,
                taxonomy=tax,
            )
            if ev is not None:
                out_events.append(ev)
        return "parsed", out_events

    if source_id in ("fed_press", "hkex_news"):
        diag, items = news.parse_source_rss(source_id, body, retrieved_at=rec_utc, run_mode="live_observation")
        if diag.status != "parsed":
            return diag.status, []
        for item in items:
            raw_span, ev_date, ev_end, dprec = _extract_official_timing_fields(
                source_id, item.title, item.published_at
            )
            subj, act, obj, rep = _extract_official_4tuple(source_id, item.title, item.published_at)
            ev = normalize_to_v3_event(
                source_id=source_id,
                source_tier="tier_a_official",
                source_license=lic,
                locator=item.item_url,
                title=item.title,
                summary=item.title,
                published_at=item.published_at,
                received_at=rec_utc,
                run_id=run_id,
                subject=subj,
                action=act,
                object_name=obj,
                report_period=rep,
                raw_time_span=raw_span,
                event_date=ev_date,
                event_date_end=ev_end,
                date_precision=dprec,
                impact_level="high" if source_id == "fed_press" else "medium",
                record_kind=record_kind,
                taxonomy=tax,
            )
            if ev is not None:
                out_events.append(ev)
        return "parsed", out_events

    return "unsupported", []


def import_v1_news_evidence_db(
    v1_db_path: str | Path,
    *,
    event_store: V3EventStore,
    market_store: V3MarketStore | None = None,
    record_kind: str = "formal",
    received_at_override: str | None = None,
) -> dict[str, Any]:
    """Read-only one-way import of V1 SQLite `multi_news_items` and `daily_evidence` (nvidia_ir, bls_macro)."""
    src = external_path(v1_db_path)
    if not src.is_file():
        raise Invalid(f"v1_news_db_not_found:{src}")
    uri = src.as_uri() + "?mode=ro"
    candidates: list[dict[str, Any]] = []
    macro_obs: list[dict[str, Any]] = []
    skipped_non_live_v1_rows = 0
    override_utc = normalize_utc_key(received_at_override) if received_at_override is not None else None
    override_dt = instant(override_utc) if override_utc is not None else None

    with closing(sqlite3.connect(uri, uri=True)) as v1_conn:
        v1_conn.row_factory = sqlite3.Row
        tables = {
            r[0]
            for r in v1_conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        db_verified_live = False
        if "daily_store_mode" in tables:
            mode_cols = {
                r["name"] for r in v1_conn.execute("PRAGMA table_info(daily_store_mode)").fetchall()
            }
            if "mode" in mode_cols:
                mode_rows = [
                    str(r["mode"])
                    for r in v1_conn.execute("SELECT mode FROM daily_store_mode").fetchall()
                ]
                db_verified_live = bool(mode_rows) and all(m == "official_https" for m in mode_rows)

        if "multi_news_items" in tables:
            cols = {
                r["name"] for r in v1_conn.execute("PRAGMA table_info(multi_news_items)").fetchall()
            }
            has_run_mode = "run_mode" in cols
            for row in v1_conn.execute("SELECT * FROM multi_news_items").fetchall():
                if record_kind in ("formal", "shadow") and (not has_run_mode or row["run_mode"] != "live_observation"):
                    skipped_non_live_v1_rows += 1
                    continue
                sid = row["source_id"]
                if sid == "sec_edgar":
                    continue
                if sid not in OFFICIAL_EVENT_SOURCES:
                    continue
                raw_ret_utc = normalize_utc_key(row["retrieved_at"])
                raw_pub_utc = normalize_utc_key(row["published_at"])
                floor_utc = max(raw_ret_utc, raw_pub_utc)
                if override_dt is not None and override_dt < instant(floor_utc):
                    raise Invalid(f"v1_import_received_at_backdate_forbidden:{sid}")
                rec = override_utc or floor_utc
                raw_span, ev_date, ev_end, dprec = _extract_official_timing_fields(
                    sid, row["title"], row["published_at"]
                )
                subj, act, obj, rep = _extract_official_4tuple(sid, row["title"], row["published_at"])
                imp_lvl = "unknown"
                if sid == "cninfo_disclosure":
                    subj = extract_cninfo_entity_name(row["title"])
                    imp_lvl = classify_cninfo_impact_level(row["title"])
                ev = normalize_to_v3_event(
                    source_id=sid,
                    source_tier="tier_a_official",
                    source_license=OFFICIAL_SOURCE_LICENSES.get(sid, "v1_public_official"),
                    locator=row["item_url"],
                    title=row["title"],
                    summary=row["title"],
                    published_at=row["published_at"],
                    received_at=rec,
                    run_id=f"v1-import:{src.name}",
                    subject=subj,
                    action=act,
                    object_name=obj,
                    report_period=rep,
                    raw_time_span=raw_span,
                    event_date=ev_date,
                    event_date_end=ev_end,
                    date_precision=dprec,
                    impact_level=imp_lvl,
                    record_kind=record_kind,
                    taxonomy=event_store.taxonomy,
                )
                if ev is not None:
                    candidates.append(ev)

        import_now_utc = normalize_utc_key(stamp(event_store.clock()))
        max_bls_floor_utc: str | None = None
        if "daily_evidence" in tables:
            for row in v1_conn.execute("SELECT source, document FROM daily_evidence").fetchall():
                esrc = row["source"]
                if esrc == "nvidia_ir":
                    try:
                        nv_rows = json.loads(row["document"])
                    except ValueError:
                        nv_rows = []
                    for r in nv_rows if isinstance(nv_rows, list) else ():
                        if not isinstance(r, Mapping):
                            continue
                        if record_kind in ("formal", "shadow"):
                            if "run_mode" in r:
                                if r.get("run_mode") != "live_observation":
                                    skipped_non_live_v1_rows += 1
                                    continue
                            elif not db_verified_live:
                                skipped_non_live_v1_rows += 1
                                continue
                        raw_pub_str = r.get("published_at")
                        receipt_cands = [
                            normalize_utc_key(str(v))
                            for k in ("retrieved_at", "fetched_at", "received_at")
                            for v in (r.get(k),)
                            if v is not None and str(v).strip()
                        ]
                        pub_cands = (
                            [normalize_utc_key(str(raw_pub_str))]
                            if raw_pub_str is not None and str(raw_pub_str).strip()
                            else []
                        )
                        floor_cands = receipt_cands + pub_cands if receipt_cands else [import_now_utc, *pub_cands]
                        floor_utc = max(floor_cands)
                        if override_dt is not None and override_dt < instant(floor_utc):
                            raise Invalid("v1_import_received_at_backdate_forbidden:nvidia_ir")
                        rec = override_utc or floor_utc
                        pub_at = str(raw_pub_str or rec)
                        nv_title = str(r.get("title", ""))
                        raw_span, ev_date, ev_end, dprec = _extract_official_timing_fields(
                            "nvidia_ir", nv_title, pub_at
                        )
                        subj, act, obj, rep = _extract_official_4tuple("nvidia_ir", nv_title, pub_at)
                        ev = normalize_to_v3_event(
                            source_id="nvidia_ir",
                            source_tier="tier_a_official",
                            source_license=OFFICIAL_SOURCE_LICENSES["nvidia_ir"],
                            locator=str(r.get("item_url", "https://nvidianews.nvidia.com/")),
                            title=nv_title,
                            summary=nv_title,
                            published_at=pub_at,
                            received_at=rec,
                            run_id=f"v1-sidecar:{src.name}",
                            subject=subj,
                            action=act,
                            object_name=obj,
                            report_period=rep,
                            raw_time_span=raw_span,
                            event_date=ev_date,
                            event_date_end=ev_end,
                            date_precision=dprec,
                            impact_sectors=("SW_ELECTRONICS", "SW_COMPUTER"),
                            impact_level="medium",
                            record_kind=record_kind,
                            taxonomy=event_store.taxonomy,
                        )
                        if ev is not None:
                            candidates.append(ev)
                elif esrc == "bls_macro":
                    try:
                        bls_rows = json.loads(row["document"])
                    except ValueError:
                        bls_rows = []
                    for r in bls_rows if isinstance(bls_rows, list) else ():
                        if not isinstance(r, Mapping):
                            continue
                        if record_kind in ("formal", "shadow"):
                            if "run_mode" in r:
                                if r.get("run_mode") != "live_observation":
                                    skipped_non_live_v1_rows += 1
                                    continue
                            elif not db_verified_live:
                                skipped_non_live_v1_rows += 1
                                continue
                        sid = str(r.get("series_id", ""))
                        if sid not in BLS_SERIES_IDS:
                            continue
                        try:
                            yr = int(r["year"])
                            mon = int(str(r["period"])[1:])
                            val_dec = Decimal(str(r["value"]).strip())
                        except Exception:
                            continue
                        if not (1 <= mon <= 12) or not val_dec.is_finite():
                            continue
                        obs_date, rel_utc = _conservative_bls_release_utc(yr, mon)
                        bls_receipt_cands = [
                            normalize_utc_key(str(r[ts_key]).strip())
                            for ts_key in ("retrieved_at", "fetched_at", "received_at")
                            if r.get(ts_key) is not None and str(r[ts_key]).strip()
                        ]
                        bls_floor_utc = max([rel_utc, *bls_receipt_cands]) if bls_receipt_cands else max(import_now_utc, rel_utc)
                        if override_dt is not None and override_dt < instant(bls_floor_utc):
                            raise Invalid(f"v1_import_received_at_backdate_forbidden:bls_macro:{sid}:{yr:04d}-M{mon:02d}")
                        if max_bls_floor_utc is None or bls_floor_utc > max_bls_floor_utc:
                            max_bls_floor_utc = bls_floor_utc
                        macro_obs.append(
                            {
                                "series_id": sid,
                                "region": "US",
                                "period_key": f"{yr:04d}-M{mon:02d}",
                                "observation_date": obs_date,
                                "value": str(val_dec),
                                "unit": _BLS_META[sid]["unit"],
                                "released_at": rel_utc,
                                "source_id": "bls_macro",
                                "source_license": OFFICIAL_SOURCE_LICENSES["bls_macro"],
                            }
                        )

    ev_res = event_store.ingest_normalized_events(candidates, record_kind=record_kind) if candidates else {
        "status": "EMPTY",
        "created_events": 0,
        "merged_evidence": 0,
    }
    macro_res = None
    if macro_obs and market_store is not None:
        bls_batch_rec = (
            override_utc
            if override_utc is not None
            else max(normalize_utc_key(stamp(event_store.clock())), max_bls_floor_utc or "")
        )
        macro_res = market_store.ingest_domain_batch(
            {
                "run_id": f"v1-bls-import:{record_kind}:{src.name}",
                "record_kind": record_kind,
                "origin_kind": "historical_backfill",
                "domain": "macro",
                "provider_id": "v1_daily_evidence_ro_import",
                "source_id": "bls_macro",
                "source_license": OFFICIAL_SOURCE_LICENSES["bls_macro"],
                "trade_date": macro_obs[-1]["observation_date"],
                "received_at": bls_batch_rec,
                "macro_observations": macro_obs,
            }
        )
    return {
        "status": "OK",
        "source_db": str(src),
        "events_ingested": ev_res,
        "macro_observations_imported": len(macro_obs),
        "macro_batch": macro_res,
        "skipped_non_live_v1_rows": skipped_non_live_v1_rows,
    }


def collect_v3_sources(
    *,
    event_store: V3EventStore,
    market_store: V3MarketStore | None = None,
    as_of_utc: str | None = None,
    run_id: str | None = None,
    record_kind: str = "formal",
    allow_network: bool = False,
    transport: Callable[[dict[str, Any]], tuple[int, dict[str, str], bytes]] | None = None,
    include_official: bool = True,
    include_fast_news: bool = True,
    clock: Callable[[], datetime] | None = None,
) -> dict[str, Any]:
    """Collect Tier A official sources + BLS macro + Tier B Chinese fast news with real post-capture received_at."""
    if type(allow_network) is not bool:
        raise Invalid("allow_network_must_be_bool")
    if record_kind not in ALLOWED_RECORD_KINDS:
        raise Invalid(f"invalid_record_kind:{record_kind}")
    if transport is None:
        if allow_network is not True:
            raise Invalid("network_opt_in_required")
        assert_non_ci_network_allowed()

    active_clock = clock or event_store.clock
    cutoff_utc = normalize_utc_key(as_of_utc) if as_of_utc else None
    req_utc = cutoff_utc or normalize_utc_key(active_clock())
    now_dt = instant(req_utc)
    clean_run = text(run_id or f"v3-sources-{req_utc[:10]}-{record_kind}", "run_id", 100).strip()

    raw_official: dict[str, bytes] = {}
    raw_cninfo: list[bytes] = []
    cninfo_errs: list[str] = []
    raw_bls: bytes | None = None
    raw_fast: dict[str, bytes] = {}
    source_outcomes: dict[str, Any] = {}

    if include_official:
        for sid in ("fed_press", "hkex_news", "nvidia_ir"):
            try:
                chosen_body: bytes | None = None
                probe_status = "empty"
                for attempt in (1, 2):
                    req = fetch._request_for(sid, attempt, now_dt)
                    body, _ = fetch_with_retry(
                        req,
                        allow_network=allow_network,
                        transport=transport,
                        max_attempts=2,
                    )
                    probe_st, probe_evs = parse_official_source_body(
                        sid,
                        body,
                        received_at=req_utc,
                        run_id=clean_run,
                        record_kind=record_kind,
                        taxonomy=event_store.taxonomy,
                    )
                    probe_status = probe_st
                    if probe_st == "parsed" and probe_evs:
                        chosen_body = body
                        break
                if chosen_body is not None:
                    raw_official[sid] = chosen_body
                else:
                    source_outcomes[sid] = {"status": probe_status, "count": 0}
            except Invalid as exc:
                source_outcomes[sid] = {"status": "failed", "reason": exc.args[0] if exc.args else "error"}

        # CNINFO SZSE + SSE POST
        for attempt in (1, 2):  # 1=SZSE, 2=SSE
            try:
                req = fetch._request_for("cninfo_disclosure", attempt, now_dt)
                body, _ = fetch_with_retry(req, allow_network=allow_network, transport=transport, max_attempts=2)
                raw_cninfo.append(body)
            except Invalid as exc:
                cninfo_errs.append(exc.args[0] if exc.args else "error")

        # BLS Macro POST API
        try:
            bls_req = build_bls_api_request(req_utc)
            bls_body, _ = fetch_with_retry(bls_req, allow_network=allow_network, transport=transport, max_attempts=2)
            raw_bls = bls_body
        except Invalid as exc:
            source_outcomes["bls_macro"] = {"status": "failed", "reason": exc.args[0] if exc.args else "error"}

    fast_parsers = {
        "sina_7x24_finance": parse_sina_7x24_finance,
        "eastmoney_fast_news": parse_eastmoney_fast_news,
        "wallstreetcn_lives": parse_wallstreetcn_lives,
    }
    if include_fast_news:
        for sid in NEW_NEWS_SOURCES:
            try:
                chosen_fast: bytes | None = None
                last_st = "empty"
                for attempt in (1, 2):
                    req = build_endpoint_request(sid, attempt_num=attempt)
                    body = dispatch_v3_request(req, allow_network=allow_network, transport=transport)
                    parsed_probe = fast_parsers[sid](
                        body,
                        received_at=req_utc,
                        run_id=clean_run,
                        taxonomy=event_store.taxonomy,
                    )
                    last_st = parsed_probe.status
                    if parsed_probe.status == "PARSED":
                        chosen_fast = body
                        break
                if chosen_fast is not None:
                    raw_fast[sid] = chosen_fast
                else:
                    source_outcomes[sid] = {"status": last_st, "count": 0}
            except Invalid as exc:
                source_outcomes[sid] = {"status": "failed", "reason": exc.args[0] if exc.args else "error"}

    # Defense 2 / P0-04: Bind actual received_at from runtime clock AFTER all capture completes; verify <= as_of_utc.
    rec_utc = normalize_utc_key(active_clock())
    if cutoff_utc is not None and rec_utc > cutoff_utc:
        raise Invalid("capture_received_after_as_of_utc")

    all_events: list[dict[str, Any]] = []
    macro_obs_all: list[dict[str, Any]] = []

    for sid, body in raw_official.items():
        st, evs = parse_official_source_body(
            sid,
            body,
            received_at=rec_utc,
            run_id=clean_run,
            record_kind=record_kind,
            taxonomy=event_store.taxonomy,
        )
        all_events.extend(evs)
        source_outcomes[sid] = {"status": st, "count": len(evs)}

    if include_official:
        cninfo_total = 0
        for body in raw_cninfo:
            try:
                _, evs = parse_official_source_body(
                    "cninfo_disclosure",
                    body,
                    received_at=rec_utc,
                    run_id=clean_run,
                    record_kind=record_kind,
                    taxonomy=event_store.taxonomy,
                )
                all_events.extend(evs)
                cninfo_total += len(evs)
            except Invalid as exc:
                cninfo_errs.append(exc.args[0] if exc.args else "error")
        source_outcomes["cninfo_disclosure"] = {
            "status": "parsed" if cninfo_total > 0 else ("failed" if cninfo_errs else "empty"),
            "count": cninfo_total,
            "errors": cninfo_errs,
        }

    if raw_bls is not None:
        try:
            m_obs, m_evs = parse_bls_api_observations(
                raw_bls,
                received_at=rec_utc,
                run_id=clean_run,
                record_kind=record_kind,
                taxonomy=event_store.taxonomy,
            )
            macro_obs_all.extend(m_obs)
            all_events.extend(m_evs)
            source_outcomes["bls_macro"] = {
                "status": "parsed" if (m_obs or m_evs) else "empty",
                "macro_observations": len(m_obs),
                "events": len(m_evs),
            }
        except Invalid as exc:
            source_outcomes["bls_macro"] = {"status": "failed", "reason": exc.args[0] if exc.args else "error"}

    for sid, body in raw_fast.items():
        try:
            parsed_res = fast_parsers[sid](
                body,
                received_at=rec_utc,
                run_id=clean_run,
                taxonomy=event_store.taxonomy,
            )
            kept = 0
            for cand in parsed_res.candidates:
                ev = _candidate_to_v3_event_dict(
                    cand,
                    source_tier="tier_b_fast_news",
                    record_kind=record_kind,
                    taxonomy=event_store.taxonomy,
                )
                if ev is not None:
                    all_events.append(ev)
                    kept += 1
            source_outcomes[sid] = {"status": parsed_res.status, "count": kept}
        except Invalid as exc:
            source_outcomes[sid] = {"status": "failed", "reason": exc.args[0] if exc.args else "error"}

    ev_ingest_res = (
        event_store.ingest_normalized_events(all_events, record_kind=record_kind)
        if all_events
        else {"status": "EMPTY", "created_events": 0, "merged_evidence": 0}
    )

    macro_ingest_res = None
    if macro_obs_all and market_store is not None:
        macro_ingest_res = market_store.ingest_domain_batch(
            {
                "run_id": f"{clean_run}:bls_macro",
                "record_kind": record_kind,
                "origin_kind": "live_capture",
                "domain": "macro",
                "provider_id": "bls_public_api",
                "source_id": "bls_macro",
                "source_license": OFFICIAL_SOURCE_LICENSES["bls_macro"],
                "trade_date": rec_utc[:10],
                "received_at": rec_utc,
                "macro_observations": macro_obs_all,
            }
        )

    return {
        "status": "OK",
        "record_kind": record_kind,
        "received_at_utc": rec_utc,
        "source_outcomes": source_outcomes,
        "events_summary": ev_ingest_res,
        "macro_summary": macro_ingest_res,
    }


def _cli(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="V3 Stage 2 source collector & importer")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_col = sub.add_parser("collect", help="Collect Tier A official + BLS + Tier B fast news")
    p_col.add_argument("--data-dir", default=str(default_v3_data_dir()))
    p_col.add_argument("--record-kind", default="formal", choices=sorted(ALLOWED_RECORD_KINDS))
    p_col.add_argument("--as-of-utc", default=None)
    p_col.add_argument("--run-id", default=None)
    p_col.add_argument("--allow-network", action="store_true")

    p_imp1 = sub.add_parser("import-v1", help="Read-only import from V1 SQLite DB")
    p_imp1.add_argument("--v1-db", required=True)
    p_imp1.add_argument("--data-dir", default=str(default_v3_data_dir()))
    p_imp1.add_argument("--record-kind", default="formal", choices=sorted(ALLOWED_RECORD_KINDS))

    p_imp2 = sub.add_parser("import-v2", help="Read-only import from V2 events SQLite DB")
    p_imp2.add_argument("--v2-db", required=True)
    p_imp2.add_argument("--data-dir", default=str(default_v3_data_dir()))
    p_imp2.add_argument("--record-kind", default="formal", choices=sorted(ALLOWED_RECORD_KINDS))

    args = parser.parse_args(argv)
    if getattr(args, "allow_network", False):
        assert_non_ci_network_allowed()
    root = external_v3_dir(args.data_dir)
    with V3EventStore(root / "v3_events.sqlite3") as estore, V3MarketStore(root / "v3_market.sqlite3") as mstore:
        if args.cmd == "collect":
            out = collect_v3_sources(
                event_store=estore,
                market_store=mstore,
                as_of_utc=args.as_of_utc,
                run_id=args.run_id,
                record_kind=args.record_kind,
                allow_network=args.allow_network,
            )
        elif args.cmd == "import-v1":
            out = import_v1_news_evidence_db(
                args.v1_db,
                event_store=estore,
                market_store=mstore,
                record_kind=args.record_kind,
            )
        elif args.cmd == "import-v2":
            out = estore.import_from_v2_event_db(args.v2_db, record_kind=args.record_kind)
        else:
            return 1
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    return _cli(argv)


if __name__ == "__main__":
    raise SystemExit(main())
