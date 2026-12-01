import re
import os
import html
import hmac
import hashlib
import logging
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from itertools import zip_longest
from urllib.parse import urlencode
from flask import Flask, request, jsonify
from supabase import create_client
from apscheduler.schedulers.blocking import BlockingScheduler
import feedparser
import requests
from auto_listings import matches_auto, parse_sales, read_specs

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(message)s')

SUPABASE_URL = os.environ["SUPABASE_URL"]
SUPABASE_KEY = os.environ["SUPABASE_KEY"]
SUPABASE_SERVICE_KEY = os.environ.get("SUPABASE_SERVICE_KEY")
BOT_TOKEN = os.environ["BOT_TOKEN"]
RESEND_API_KEY = os.environ["RESEND_API_KEY"]
RUN_FULL_SS_SCAN = os.environ.get("RUN_FULL_SS_SCAN", "false").lower() in ("1", "true", "yes", "on")
LOG_SKIPS = os.environ.get("LOG_SKIPS", "false").lower() in ("1", "true", "yes", "on")
RUN_FOR_USER_API_KEY = os.environ.get("RUN_FOR_USER_API_KEY")
try:
    SS_FULL_SCAN_MAX_PAGES = int(os.environ.get("SS_FULL_SCAN_MAX_PAGES", "20"))
except ValueError:
    logging.warning("Invalid SS_FULL_SCAN_MAX_PAGES; using 20")
    SS_FULL_SCAN_MAX_PAGES = 20
try:
    MANUAL_SCAN_COOLDOWN_SECONDS = max(0, int(os.environ.get("MANUAL_SCAN_COOLDOWN_SECONDS", "300")))
except ValueError:
    logging.warning("Invalid MANUAL_SCAN_COOLDOWN_SECONDS; using 300")
    MANUAL_SCAN_COOLDOWN_SECONDS = 300
try:
    SCAN_MAX_CONCURRENCY = max(1, int(os.environ.get("SCAN_MAX_CONCURRENCY", "2")))
except ValueError:
    logging.warning("Invalid SCAN_MAX_CONCURRENCY; using 2")
    SCAN_MAX_CONCURRENCY = 2
try:
    CITY24_LATEST_MAX_PAGES = max(1, int(os.environ.get("CITY24_LATEST_MAX_PAGES", "1")))
except ValueError:
    logging.warning("Invalid CITY24_LATEST_MAX_PAGES; using 1")
    CITY24_LATEST_MAX_PAGES = 1
try:
    SOURCE_FETCH_DELAY_SECONDS = max(0.0, float(os.environ.get("SOURCE_FETCH_DELAY_SECONDS", "0.1")))
except ValueError:
    logging.warning("Invalid SOURCE_FETCH_DELAY_SECONDS; using 0.1")
    SOURCE_FETCH_DELAY_SECONDS = 0.1

if not SUPABASE_SERVICE_KEY:
    raise RuntimeError("SUPABASE_SERVICE_KEY is required for backend admin operations")
if SUPABASE_SERVICE_KEY == SUPABASE_KEY:
    raise RuntimeError("SUPABASE_SERVICE_KEY must be a dedicated service-role key, not SUPABASE_KEY")

supabase = create_client(SUPABASE_URL, SUPABASE_KEY)
supabase_admin = create_client(SUPABASE_URL, SUPABASE_SERVICE_KEY)

flask_app = Flask(__name__)
scan_semaphore = threading.BoundedSemaphore(SCAN_MAX_CONCURRENCY)
manual_scan_lock = threading.Lock()
manual_scans_running = set()
manual_scan_last_started = {}
guest_source_cache = {}
guest_source_lock = threading.Lock()

CITY24_DISTRICT_MAP = {
    "centrs":                   {"city": 245396, "district": 270700},
    "agenskalns":               {"city": 245396, "district": 270733},
    "aplokciems":               {"city": 245396, "district": 270729},
    "bergi":                    {"city": 245396, "district": 270722},
    "bierini":                  {"city": 245396, "district": 270721},
    "bolderaja":                {"city": 245396, "district": 270716},
    "breksi":                   {"city": 245396, "district": 270749},
    "ciekurkalns":              {"city": 245396, "district": 270699},
    "darzciems":                {"city": 245396, "district": 270723},
    "daugavgriva":              {"city": 245396, "district": 270728},
    "dreilini":                 {"city": 245396, "district": 270724},
    "dzeguzkalns":              {"city": 245396, "district": None},
    "grizinkalns":              {"city": 245396, "district": 270737},
    "ilguciems":                {"city": 245396, "district": 270738},
    "imanta":                   {"city": 245396, "district": 270736},
    "jaunciems":                {"city": 245396, "district": 270730},
    "jugla":                    {"city": 245396, "district": 270726},
    "kengarags":                {"city": 245396, "district": 270748},
    "kipsala":                  {"city": 245396, "district": None},
    "kliversala":               {"city": 245396, "district": 270745},
    "krasta-r-ns":              {"city": 245396, "district": 270739},
    "latgales-priekspilseta":   {"city": 245396, "district": 270742},
    "mangali":                  {"city": 245396, "district": 270744},
    "mezaparks":                {"city": 245396, "district": 270740},
    "mezciems":                 {"city": 245396, "district": 270703},
    "plavnieki":                {"city": 245396, "district": 270709},
    "purvciems":                {"city": 245396, "district": 270704},
    "sarkandaugava":            {"city": 245396, "district": 270707},
    "sampeteris":               {"city": 245396, "district": 270705},
    "teika":                    {"city": 245396, "district": 270708},
    "tornakalns":               {"city": 245396, "district": 270712},
    "vecaki":                   {"city": 245396, "district": 270711},
    "vecmilgravis":             {"city": 245396, "district": 270719},
    "vecriga":                  {"city": 245396, "district": 270718},
    "ziepniekkalns":            {"city": 245396, "district": 270714},
    "zolitude":                 {"city": 245396, "district": 270715},
    "pardaugava":               {"city": 245396, "district": 270701},
    "zasulauks":                {"city": 245396, "district": 270713},
    "vef":                      {"city": 245396, "district": None},
    "riga":                     {"city": 245396, "district": None},
    "jurmala":                  {"city": 245372, "district": None},
    "sigulda":                  {"city": 245404, "district": None},
    "salaspils":                {"city": 245400, "district": None},
    "marupe":                   {"city": 245387, "district": None},
    "olaine":                   {"city": 245389, "district": None},
    "adazu-nov":                {"city": 245423, "district": None},
    "stopini":                  {"city": 245689, "district": None},
    "riga-region":              {"city": 245330, "district": None},
    "aizkraukle-and-reg":       {"city": 245346, "district": None},
    "aluksne-and-reg":          {"city": 245350, "district": None},
    "balvi-and-reg":            None,
    "bauska-and-reg":           {"city": 245356, "district": None},
    "cesis-and-reg":            {"city": 245359, "district": None},
    "daugavpils-and-reg":       {"city": 245361, "district": None},
    "dobele-and-reg":           {"city": 245362, "district": None},
    "gulbene-and-reg":          {"city": 245365, "district": None},
    "jekabpils-and-reg":        {"city": 245371, "district": None},
    "jelgava-and-reg":          {"city": 245370, "district": None},
    "kraslava-and-reg":         {"city": 245375, "district": None},
    "kuldiga-and-reg":          {"city": 245376, "district": None},
    "liepaja-and-reg":          {"city": 245379, "district": None},
    "limbadzi-and-reg":         None,
    "ludza-and-reg":            {"city": 245382, "district": None},
    "madona-and-reg":           {"city": 245385, "district": None},
    "ogre-and-reg":             {"city": 245388, "district": None},
    "preili-and-reg":           None,
    "rezekne-and-reg":          {"city": 245395, "district": None},
    "saldus-and-reg":           None,
    "talsi-and-reg":            {"city": 245411, "district": None},
    "tukums-and-reg":           {"city": 245412, "district": None},
    "valka-and-reg":            None,
    "valmiera-and-reg":         {"city": 245415, "district": None},
    "ventspils-and-reg":        {"city": 245418, "district": None},
}

APARTMENT_BUY_FEEDS = {
    "riga": "https://www.ss.lv/lv/real-estate/flats/riga/all/sell/rss/",
    "centrs": "https://www.ss.lv/lv/real-estate/flats/riga/centre/sell/rss/",
    "agenskalns": "https://www.ss.lv/lv/real-estate/flats/riga/agenskalns/sell/rss/",
    "aplokciems": "https://www.ss.lv/lv/real-estate/flats/riga/aplokciems/sell/rss/",
    "bergi": "https://www.ss.lv/lv/real-estate/flats/riga/bergi/sell/rss/",
    "bierini": "https://www.ss.lv/lv/real-estate/flats/riga/bierini/sell/rss/",
    "bolderaja": "https://www.ss.lv/lv/real-estate/flats/riga/bolderaja/sell/rss/",
    "breksi": "https://www.ss.lv/lv/real-estate/flats/riga/breksi/sell/rss/",
    "ciekurkalns": "https://www.ss.lv/lv/real-estate/flats/riga/ciekurkalns/sell/rss/",
    "darzciems": "https://www.ss.lv/lv/real-estate/flats/riga/darzciems/sell/rss/",
    "daugavgriva": "https://www.ss.lv/lv/real-estate/flats/riga/daugavgriva/sell/rss/",
    "dreilini": "https://www.ss.lv/lv/real-estate/flats/riga/dreilini/sell/rss/",
    "dzeguzkalns": "https://www.ss.lv/lv/real-estate/flats/riga/dzeguzkalns/sell/rss/",
    "grizinkalns": "https://www.ss.lv/lv/real-estate/flats/riga/grizinkalns/sell/rss/",
    "ilguciems": "https://www.ss.lv/lv/real-estate/flats/riga/ilguciems/sell/rss/",
    "imanta": "https://www.ss.lv/lv/real-estate/flats/riga/imanta/sell/rss/",
    "jaunciems": "https://www.ss.lv/lv/real-estate/flats/riga/jaunciems/sell/rss/",
    "jugla": "https://www.ss.lv/lv/real-estate/flats/riga/jugla/sell/rss/",
    "kengarags": "https://www.ss.lv/lv/real-estate/flats/riga/kengarags/sell/rss/",
    "kipsala": "https://www.ss.lv/lv/real-estate/flats/riga/kipsala/sell/rss/",
    "kliversala": "https://www.ss.lv/lv/real-estate/flats/riga/kliversala/sell/rss/",
    "krasta-r-ns": "https://www.ss.lv/lv/real-estate/flats/riga/krasta-r-ns/sell/rss/",
    "latgales-priekspilseta": "https://www.ss.lv/lv/real-estate/flats/riga/latgales-priekspilseta/sell/rss/",
    "mangali": "https://www.ss.lv/lv/real-estate/flats/riga/mangali/sell/rss/",
    "mezaparks": "https://www.ss.lv/lv/real-estate/flats/riga/mezaparks/sell/rss/",
    "mezciems": "https://www.ss.lv/lv/real-estate/flats/riga/mezciems/sell/rss/",
    "plavnieki": "https://www.ss.lv/lv/real-estate/flats/riga/plavnieki/sell/rss/",
    "purvciems": "https://www.ss.lv/lv/real-estate/flats/riga/purvciems/sell/rss/",
    "sarkandaugava": "https://www.ss.lv/lv/real-estate/flats/riga/sarkandaugava/sell/rss/",
    "sampeteris": "https://www.ss.lv/lv/real-estate/flats/riga/sampeteris-pleskodāle/sell/rss/",
    "teika": "https://www.ss.lv/lv/real-estate/flats/riga/teika/sell/rss/",
    "tornakalns": "https://www.ss.lv/lv/real-estate/flats/riga/tornakalns/sell/rss/",
    "vecaki": "https://www.ss.lv/lv/real-estate/flats/riga/vecaki/sell/rss/",
    "vecmilgravis": "https://www.ss.lv/lv/real-estate/flats/riga/vecmilgravis/sell/rss/",
    "vecriga": "https://www.ss.lv/lv/real-estate/flats/riga/vecriga/sell/rss/",
    "ziepniekkalns": "https://www.ss.lv/lv/real-estate/flats/riga/ziepniekkalns/sell/rss/",
    "zolitude": "https://www.ss.lv/lv/real-estate/flats/riga/zolitude/sell/rss/",
    "pardaugava": "https://www.ss.lv/lv/real-estate/flats/riga/pardaugava/sell/rss/",
    "zasulauks": "https://www.ss.lv/lv/real-estate/flats/riga/zasulauks/sell/rss/",
    "vef": "https://www.ss.lv/lv/real-estate/flats/riga/vef/sell/rss/",
    "jurmala": "https://www.ss.lv/lv/real-estate/flats/jurmala/all/sell/rss/",
    "riga-region": "https://www.ss.lv/lv/real-estate/flats/riga-region/all/sell/rss/",
    "adazu-nov": "https://www.ss.lv/lv/real-estate/flats/riga-region/adazu-nov/sell/rss/",
    "sigulda": "https://www.ss.lv/lv/real-estate/flats/riga-region/sigulda/sell/rss/",
    "salaspils": "https://www.ss.lv/lv/real-estate/flats/riga-region/salaspils/sell/rss/",
    "marupe": "https://www.ss.lv/lv/real-estate/flats/riga-region/marupe/sell/rss/",
    "olaine": "https://www.ss.lv/lv/real-estate/flats/riga-region/olaine/sell/rss/",
    "stopini": "https://www.ss.lv/lv/real-estate/flats/riga-region/stopini/sell/rss/",
    "aizkraukle-and-reg": "https://www.ss.lv/lv/real-estate/flats/aizkraukle-and-reg/sell/rss/",
    "aluksne-and-reg": "https://www.ss.lv/lv/real-estate/flats/aluksne-and-reg/sell/rss/",
    "balvi-and-reg": "https://www.ss.lv/lv/real-estate/flats/balvi-and-reg/sell/rss/",
    "bauska-and-reg": "https://www.ss.lv/lv/real-estate/flats/bauska-and-reg/sell/rss/",
    "cesis-and-reg": "https://www.ss.lv/lv/real-estate/flats/cesis-and-reg/sell/rss/",
    "daugavpils-and-reg": "https://www.ss.lv/lv/real-estate/flats/daugavpils-and-reg/sell/rss/",
    "dobele-and-reg": "https://www.ss.lv/lv/real-estate/flats/dobele-and-reg/sell/rss/",
    "gulbene-and-reg": "https://www.ss.lv/lv/real-estate/flats/gulbene-and-reg/sell/rss/",
    "jekabpils-and-reg": "https://www.ss.lv/lv/real-estate/flats/jekabpils-and-reg/sell/rss/",
    "jelgava-and-reg": "https://www.ss.lv/lv/real-estate/flats/jelgava-and-reg/sell/rss/",
    "kraslava-and-reg": "https://www.ss.lv/lv/real-estate/flats/kraslava-and-reg/sell/rss/",
    "kuldiga-and-reg": "https://www.ss.lv/lv/real-estate/flats/kuldiga-and-reg/sell/rss/",
    "liepaja-and-reg": "https://www.ss.lv/lv/real-estate/flats/liepaja-and-reg/sell/rss/",
    "limbadzi-and-reg": "https://www.ss.lv/lv/real-estate/flats/limbadzi-and-reg/sell/rss/",
    "ludza-and-reg": "https://www.ss.lv/lv/real-estate/flats/ludza-and-reg/sell/rss/",
    "madona-and-reg": "https://www.ss.lv/lv/real-estate/flats/madona-and-reg/sell/rss/",
    "ogre-and-reg": "https://www.ss.lv/lv/real-estate/flats/ogre-and-reg/sell/rss/",
    "preili-and-reg": "https://www.ss.lv/lv/real-estate/flats/preili-and-reg/sell/rss/",
    "rezekne-and-reg": "https://www.ss.lv/lv/real-estate/flats/rezekne-and-reg/sell/rss/",
    "saldus-and-reg": "https://www.ss.lv/lv/real-estate/flats/saldus-and-reg/sell/rss/",
    "talsi-and-reg": "https://www.ss.lv/lv/real-estate/flats/talsi-and-reg/sell/rss/",
    "tukums-and-reg": "https://www.ss.lv/lv/real-estate/flats/tukums-and-reg/sell/rss/",
    "valka-and-reg": "https://www.ss.lv/lv/real-estate/flats/valka-and-reg/sell/rss/",
    "valmiera-and-reg": "https://www.ss.lv/lv/real-estate/flats/valmiera-and-reg/sell/rss/",
    "ventspils-and-reg": "https://www.ss.lv/lv/real-estate/flats/ventspils-and-reg/sell/rss/",
}

APARTMENT_RENT_FEEDS = {k: v.replace("/sell/", "/hand_over/") for k, v in APARTMENT_BUY_FEEDS.items()}

HOUSE_BUY_FEEDS = {
    "riga": "https://www.ss.lv/lv/real-estate/homes-summer-residences/riga/sell/rss/",
    "centrs": "https://www.ss.lv/lv/real-estate/homes-summer-residences/riga/centre/sell/rss/",
    "agenskalns": "https://www.ss.lv/lv/real-estate/homes-summer-residences/riga/agenskalns/sell/rss/",
    "bolderaja": "https://www.ss.lv/lv/real-estate/homes-summer-residences/riga/bolderaja/sell/rss/",
    "daugavgriva": "https://www.ss.lv/lv/real-estate/homes-summer-residences/riga/daugavgriva/sell/rss/",
    "ilguciems": "https://www.ss.lv/lv/real-estate/homes-summer-residences/riga/ilguciems/sell/rss/",
    "imanta": "https://www.ss.lv/lv/real-estate/homes-summer-residences/riga/imanta/sell/rss/",
    "jugla": "https://www.ss.lv/lv/real-estate/homes-summer-residences/riga/jugla/sell/rss/",
    "kengarags": "https://www.ss.lv/lv/real-estate/homes-summer-residences/riga/kengarags/sell/rss/",
    "mezaparks": "https://www.ss.lv/lv/real-estate/homes-summer-residences/riga/mezaparks/sell/rss/",
    "mezciems": "https://www.ss.lv/lv/real-estate/homes-summer-residences/riga/mezciems/sell/rss/",
    "purvciems": "https://www.ss.lv/lv/real-estate/homes-summer-residences/riga/purvciems/sell/rss/",
    "sarkandaugava": "https://www.ss.lv/lv/real-estate/homes-summer-residences/riga/sarkandaugava/sell/rss/",
    "teika": "https://www.ss.lv/lv/real-estate/homes-summer-residences/riga/teika/sell/rss/",
    "tornakalns": "https://www.ss.lv/lv/real-estate/homes-summer-residences/riga/tornakalns/sell/rss/",
    "vecaki": "https://www.ss.lv/lv/real-estate/homes-summer-residences/riga/vecaki/sell/rss/",
    "vecmilgravis": "https://www.ss.lv/lv/real-estate/homes-summer-residences/riga/vecmilgravis/sell/rss/",
    "ziepniekkalns": "https://www.ss.lv/lv/real-estate/homes-summer-residences/riga/ziepniekkalns/sell/rss/",
    "zolitude": "https://www.ss.lv/lv/real-estate/homes-summer-residences/riga/zolitude/sell/rss/",
    "jurmala": "https://www.ss.lv/lv/real-estate/homes-summer-residences/jurmala/all/sell/rss/",
    "riga-region": "https://www.ss.lv/lv/real-estate/homes-summer-residences/riga-region/sell/rss/",
    "adazu-nov": "https://www.ss.lv/lv/real-estate/homes-summer-residences/riga-region/adazu-nov/sell/rss/",
    "sigulda": "https://www.ss.lv/lv/real-estate/homes-summer-residences/riga-region/sigulda/sell/rss/",
    "salaspils": "https://www.ss.lv/lv/real-estate/homes-summer-residences/riga-region/salaspils/sell/rss/",
    "marupe": "https://www.ss.lv/lv/real-estate/homes-summer-residences/riga-region/marupe/sell/rss/",
    "olaine": "https://www.ss.lv/lv/real-estate/homes-summer-residences/riga-region/olaine/sell/rss/",
    "aizkraukle-and-reg": "https://www.ss.lv/lv/real-estate/homes-summer-residences/aizkraukle-and-reg/sell/rss/",
    "aluksne-and-reg": "https://www.ss.lv/lv/real-estate/homes-summer-residences/aluksne-and-reg/sell/rss/",
    "balvi-and-reg": "https://www.ss.lv/lv/real-estate/homes-summer-residences/balvi-and-reg/sell/rss/",
    "bauska-and-reg": "https://www.ss.lv/lv/real-estate/homes-summer-residences/bauska-and-reg/sell/rss/",
    "cesis-and-reg": "https://www.ss.lv/lv/real-estate/homes-summer-residences/cesis-and-reg/sell/rss/",
    "daugavpils-and-reg": "https://www.ss.lv/lv/real-estate/homes-summer-residences/daugavpils-and-reg/sell/rss/",
    "dobele-and-reg": "https://www.ss.lv/lv/real-estate/homes-summer-residences/dobele-and-reg/sell/rss/",
    "gulbene-and-reg": "https://www.ss.lv/lv/real-estate/homes-summer-residences/gulbene-and-reg/sell/rss/",
    "jekabpils-and-reg": "https://www.ss.lv/lv/real-estate/homes-summer-residences/jekabpils-and-reg/sell/rss/",
    "jelgava-and-reg": "https://www.ss.lv/lv/real-estate/homes-summer-residences/jelgava-and-reg/sell/rss/",
    "kraslava-and-reg": "https://www.ss.lv/lv/real-estate/homes-summer-residences/kraslava-and-reg/sell/rss/",
    "kuldiga-and-reg": "https://www.ss.lv/lv/real-estate/homes-summer-residences/kuldiga-and-reg/sell/rss/",
    "liepaja-and-reg": "https://www.ss.lv/lv/real-estate/homes-summer-residences/liepaja-and-reg/sell/rss/",
    "limbadzi-and-reg": "https://www.ss.lv/lv/real-estate/homes-summer-residences/limbadzi-and-reg/sell/rss/",
    "ludza-and-reg": "https://www.ss.lv/lv/real-estate/homes-summer-residences/ludza-and-reg/sell/rss/",
    "madona-and-reg": "https://www.ss.lv/lv/real-estate/homes-summer-residences/madona-and-reg/sell/rss/",
    "ogre-and-reg": "https://www.ss.lv/lv/real-estate/homes-summer-residences/ogre-and-reg/sell/rss/",
    "preili-and-reg": "https://www.ss.lv/lv/real-estate/homes-summer-residences/preili-and-reg/sell/rss/",
    "rezekne-and-reg": "https://www.ss.lv/lv/real-estate/homes-summer-residences/rezekne-and-reg/sell/rss/",
    "saldus-and-reg": "https://www.ss.lv/lv/real-estate/homes-summer-residences/saldus-and-reg/sell/rss/",
    "talsi-and-reg": "https://www.ss.lv/lv/real-estate/homes-summer-residences/talsi-and-reg/sell/rss/",
    "tukums-and-reg": "https://www.ss.lv/lv/real-estate/homes-summer-residences/tukums-and-reg/sell/rss/",
    "valka-and-reg": "https://www.ss.lv/lv/real-estate/homes-summer-residences/valka-and-reg/sell/rss/",
    "valmiera-and-reg": "https://www.ss.lv/lv/real-estate/homes-summer-residences/valmiera-and-reg/sell/rss/",
    "ventspils-and-reg": "https://www.ss.lv/lv/real-estate/homes-summer-residences/ventspils-and-reg/sell/rss/",
}

HOUSE_RENT_FEEDS = {k: v.replace("/sell/", "/hand_over/") for k, v in HOUSE_BUY_FEEDS.items()}

DISTRICT_NAMES = {
    "riga": "Rīga (visi rajoni)",
    "centrs": "Centrs",
    "agenskalns": "Āgenskalns",
    "aplokciems": "Aplokciems",
    "bergi": "Berģi",
    "bierini": "Bieriņi",
    "bolderaja": "Bolderāja",
    "breksi": "Brekši",
    "ciekurkalns": "Čiekurkalns",
    "darzciems": "Dārzciems",
    "daugavgriva": "Daugavgrīva",
    "dreilini": "Dreiliņi",
    "dzeguzkalns": "Dzegužkalns",
    "grizinkalns": "Grīziņkalns",
    "ilguciems": "Iļģuciems",
    "imanta": "Imanta",
    "jaunciems": "Jaunciems",
    "jugla": "Jugla",
    "kengarags": "Ķengarags",
    "kipsala": "Ķīpsala",
    "kliversala": "Klīversala",
    "krasta-r-ns": "Krasta rajons",
    "latgales-priekspilseta": "Latgales priekšpilsēta",
    "mangali": "Mangaļi",
    "mezaparks": "Mežaparks",
    "mezciems": "Mežciems",
    "plavnieki": "Pļavnieki",
    "purvciems": "Purvciems",
    "sarkandaugava": "Sarkandaugava",
    "sampeteris": "Šampēteris",
    "teika": "Teika",
    "tornakalns": "Torņakalns",
    "vecaki": "Vecāķi",
    "vecmilgravis": "Vecmīlgrāvis",
    "vecriga": "Vecrīga",
    "ziepniekkalns": "Ziepniekkalns",
    "zolitude": "Zolitūde",
    "pardaugava": "Pārdaugava",
    "zasulauks": "Zasulauks",
    "vef": "VEF",
    "jurmala": "Jūrmala",
    "riga-region": "Rīgas rajons",
    "adazu-nov": "Ādaži",
    "sigulda": "Sigulda",
    "salaspils": "Salaspils",
    "marupe": "Mārupes pag.",
    "olaine": "Olaine",
    "stopini": "Stopiņi",
    "aizkraukle-and-reg": "Aizkraukle un rajons",
    "aluksne-and-reg": "Alūksne un rajons",
    "balvi-and-reg": "Balvi un rajons",
    "bauska-and-reg": "Bauska un rajons",
    "cesis-and-reg": "Cēsis un rajons",
    "daugavpils-and-reg": "Daugavpils un rajons",
    "dobele-and-reg": "Dobele un rajons",
    "gulbene-and-reg": "Gulbene un rajons",
    "jekabpils-and-reg": "Jēkabpils un rajons",
    "jelgava-and-reg": "Jelgava un rajons",
    "kraslava-and-reg": "Krāslava un rajons",
    "kuldiga-and-reg": "Kuldīga un rajons",
    "liepaja-and-reg": "Liepāja un rajons",
    "limbadzi-and-reg": "Limbaži un rajons",
    "ludza-and-reg": "Ludza un rajons",
    "madona-and-reg": "Madona un rajons",
    "ogre-and-reg": "Ogre un rajons",
    "preili-and-reg": "Preiļi un rajons",
    "rezekne-and-reg": "Rēzekne un rajons",
    "saldus-and-reg": "Saldus un rajons",
    "talsi-and-reg": "Talsi un rajons",
    "tukums-and-reg": "Tukums un rajons",
    "valka-and-reg": "Valka un rajons",
    "valmiera-and-reg": "Valmiera un rajons",
    "ventspils-and-reg": "Ventspils un rajons",
}

def slugify(text):
    if not text:
        return ""
    replacements = {
        'ā': 'a', 'č': 'c', 'ē': 'e', 'ģ': 'g', 'ī': 'i',
        'ķ': 'k', 'ļ': 'l', 'ņ': 'n', 'š': 's', 'ū': 'u', 'ž': 'z',
        'Ā': 'a', 'Č': 'c', 'Ē': 'e', 'Ģ': 'g', 'Ī': 'i',
        'Ķ': 'k', 'Ļ': 'l', 'Ņ': 'n', 'Š': 's', 'Ū': 'u', 'Ž': 'z',
    }
    for k, v in replacements.items():
        text = text.replace(k, v)
    text = text.lower()
    text = re.sub(r'[^a-z0-9]+', '-', text)
    text = text.strip('-')
    return text

def load_seen_for_user(chat_id):
    result = supabase_admin.table("seen_listings").select("id").eq("chat_id", chat_id).execute()
    return set(row["id"] for row in result.data)

def save_seen_for_user(chat_id, new_ids):
    if not new_ids:
        return
    rows = [{"id": id, "chat_id": chat_id} for id in new_ids]
    supabase_admin.table("seen_listings").upsert(rows).execute()

def clean_text(value):
    if value is None:
        return ""
    return str(value).replace("\r", " ").replace("\n", " ").strip()

def escape_html(value):
    return html.escape(clean_text(value), quote=True)

def pause_after_source_request():
    if SOURCE_FETCH_DELAY_SECONDS > 0:
        time.sleep(SOURCE_FETCH_DELAY_SECONDS)

def source_get(*args, **kwargs):
    response = requests.get(*args, **kwargs)
    pause_after_source_request()
    return response

def send_telegram_message(chat_id, text):
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
    requests.post(url, json={
        "chat_id": chat_id,
        "text": text,
        "disable_web_page_preview": True
    }, timeout=30)

def send_email_message(to_email, subject, html_content):
    try:
        response = requests.post(
            "https://api.resend.com/emails",
            headers={
                "Authorization": f"Bearer {RESEND_API_KEY}",
                "Content-Type": "application/json"
            },
            json={
                "from": "Paziņojumi <no-reply@pazinojumi.lv>",
                "to": [clean_text(to_email)],
                "subject": clean_text(subject),
                "html": html_content
            },
            timeout=30
        )
        if response.status_code == 200:
            logging.info(f"Email sent to {to_email}")
        else:
            logging.error(f"Email failed: {response.status_code} {response.text}")
    except Exception as e:
        logging.error(f"Email error: {e}")

def send_push_notification(push_token, title, body, chat_id=None):
    if not push_token:
        logging.warning(f"Push skipped for {chat_id or 'unknown user'}: missing push_token")
        return False
    try:
        response = requests.post(
            "https://exp.host/--/api/v2/push/send",
            headers={
                "Accept": "application/json",
                "Content-Type": "application/json"
            },
            json={
                "to": push_token,
                "title": title,
                "body": body,
                "sound": "default",
                "data": {}
            },
            timeout=30
        )
        if response.ok:
            logging.info(f"Push sent for {chat_id or 'unknown user'}: {response.status_code} {response.text}")
            return True
        logging.error(f"Push failed for {chat_id or 'unknown user'}: {response.status_code} {response.text}")
        return False
    except Exception as e:
        logging.error(f"Push error for {chat_id or 'unknown user'}: {e}")
        return False

def save_listings_to_db(user, matches, district_names, required=False):
    global supabase_admin
    user_id = user.get("id")
    auth_user_id = user.get("auth_user_id")
    if not user_id:
        return
    rows = []
    for match in matches:
        rows.append({
            "user_id": user_id,
            "auth_user_id": auth_user_id,
            "title": match.get("title", ""),
            "price": match.get("price"),
            "rooms": match.get("rooms"),
            "area": match.get("area"),
            "district": match["title"] if user.get("category") == "auto" else district_names,
            "url": match.get("url", ""),
            "image_url": match.get("image_url"),
            "source": match.get("source", "SS.lv"),
            "seen": False,
            "saved": False,
        })
    if rows:
        try:
            supabase_admin.table("listings").insert(rows).execute()
            logging.info(f"Saved {len(rows)} listings to DB for user {user_id}")
        except Exception as e:
            logging.error(f"Failed to save listings to DB: {e}")
            if required:
                raise

CATEGORY_NAMES = {"apartment": "dzīvokļi", "house": "mājas", "land": "zemes gabali", "commercial": "komerctelpas", "auto": "auto"}
CATEGORY_ICONS = {"apartment": "🏢", "house": "🏡", "land": "🌱", "commercial": "🏢"}
RESIDENTIAL_CATEGORIES = ("apartment", "house")
SS_COMMERCIAL_SECTIONS = (
    "offices", "premises/shops", "premises/storehouses-and-storages",
    "premises/production-facilities", "premises/workshops", "premises/hangars",
    "premises/restaurants-cafe-dining-halls", "premises/saloons",
    "premises/premises-for-service-centers", "premises/buildings-and-complexes",
    "premises/training-halls", "premises/basements-and-semi-basements",
    "premises/playing-halls", "premises/other",
)

def email_unsubscribe_url(alert_id):
    if not RUN_FOR_USER_API_KEY or not alert_id:
        raise ValueError("Internal API key and alert ID are required for email unsubscribe links")
    payload = f"email-alert-unsubscribe:v1:{alert_id}"
    signature = hmac.new(RUN_FOR_USER_API_KEY.encode(), payload.encode(), hashlib.sha256).hexdigest()
    return f"https://pazinojumi.lv/unsubscribe#token=v1.{alert_id}.{signature}"


def build_email_html(matches, category, intent, district_names, unsubscribe_url=None, results_url=None):
    font = "font-family:Arial,Helvetica,sans-serif;"
    normal = f"{font}font-size:15px;line-height:22px;color:#242424;"
    muted = f"{font}font-size:14px;line-height:21px;color:#565656;"
    link_style = f"{font}font-size:14px;line-height:21px;color:#874800;text-decoration:underline;"
    button_style = f"{font}display:inline-block;background:#ffc04d;border-radius:8px;padding:11px 16px;font-size:14px;line-height:22px;font-weight:700;color:#292016;text-decoration:none;"
    count = len(matches)
    heading = "1 jauns sludinājums" if count == 1 else f"{count} jauni sludinājumi"
    context = escape_html(district_names or CATEGORY_NAMES.get(category, "Sludinājumi"))
    unsubscribe = (
        f'<p style="margin:6px 0 0;"><a href="{escape_html(unsubscribe_url)}" style="{link_style}">'
        'Atteikties no šī paziņojuma</a></p>' if unsubscribe_url else ""
    )
    items = []
    for match in matches[:10] if results_url else matches:
        title = clean_text(match.get("street") or match.get("title") or "Sludinājums")
        if category != "auto" and match.get("city_name"):
            title += ", " + clean_text(match["city_name"])
        details = []
        if category == "auto":
            data = match["auto_data"]
            if data.get("year") and str(data["year"]) not in title:
                details.append(str(data["year"]))
            if data.get("liters") is not None:
                details.append(f'{data["liters"]:.1f} l'.replace(".", ","))
            if data.get("mileage") is not None:
                details.append(f'{data["mileage"]:,} km'.replace(",", " "))
        else:
            if match.get("rooms") and category in RESIDENTIAL_CATEGORIES:
                details.append(f'{match["rooms"]} ist.')
            if match.get("area") is not None:
                details.append(format_area(match["area"]))
                unit_price = format_price_per_sqm(match.get("price"), match["area"])
                if unit_price != "Nav":
                    details.append(unit_price)
            if match.get("floor") and category in RESIDENTIAL_CATEGORIES:
                details.append(f'Stāvs: {match["floor"]}')
        details.append("City24" if match.get("source") == "City24.lv" else "SS.lv")
        price = format_price(match.get("price"))
        url = escape_html(match.get("url") or "#")
        items.append(f"""
            <tr><td style="padding:0 0 12px;">
              <table role="presentation" width="100%" cellspacing="0" cellpadding="0">
                <tr><td bgcolor="#ffffff" style="border:1px solid #e8e3d9;border-radius:8px;padding:16px;{normal}">
                  <p style="margin:0 0 4px;{normal}font-weight:700;">{escape_html(title)}</p>
                  <p style="margin:0 0 4px;{normal}font-size:18px;font-weight:700;">{escape_html(price)}</p>
                  <p style="margin:0 0 12px;{muted}">{escape_html(" · ".join(details))}</p>
                  <a href="{url}" style="{button_style}">Rādīt sludinājumu →</a>
                </td></tr>
              </table>
            </td></tr>
        """)
    results = ""
    if results_url:
        more = f"Rādīti 10 no {count}. " if count > 10 else ""
        results = (
            f'<tr><td style="padding:4px 0 12px;{muted}">'
            f'{more}<a href="{escape_html(results_url)}" style="{link_style}font-weight:700;">'
            'Skatīt visus sludinājumus →</a></td></tr>'
        )
    return f"""
    <!DOCTYPE html>
    <html lang="lv">
    <head>
      <meta charset="UTF-8">
      <meta name="viewport" content="width=device-width,initial-scale=1">
      <style>a[x-apple-data-detectors] {{ color:inherit!important; text-decoration:none!important; }}</style>
    </head>
    <body style="margin:0;background:#faf9f6;-webkit-text-size-adjust:100%;{normal}">
      <table role="presentation" width="100%" cellspacing="0" cellpadding="0" bgcolor="#faf9f6" style="border-collapse:collapse;">
        <tr><td align="center" style="padding:0 16px;">
          <table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="max-width:560px;border-collapse:collapse;text-align:left;">
            <tr><td style="padding:16px 0;{normal}">
              <h1 style="margin:0 0 4px;{font}font-size:21px;line-height:27px;color:#242424;">{heading}</h1>
              <p style="margin:0;{muted}">{context}</p>
            </td></tr>
            {"".join(items)}
            {results}
            <tr><td style="border-top:1px solid #e8e3d9;padding:8px 0 20px;{muted}">{unsubscribe}</td></tr>
          </table>
        </td></tr>
      </table>
    </body>
    </html>
    """


def normalize_int(value):
    if value is None:
        return None
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value)
    value = str(value).replace(" ", "").replace(",", "").replace(".", "")
    try:
        return int(value)
    except ValueError:
        return None

def normalize_float(value):
    if value is None:
        return None
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    value = str(value).replace(" ", "").replace(",", ".")
    try:
        return float(value)
    except ValueError:
        return None

def normalize_filter_int(value, default):
    normalized = normalize_int(value)
    return default if normalized is None else normalized

def normalize_filter_float(value, default):
    normalized = normalize_float(value)
    return default if normalized is None else normalized

def normalize_room_value(value):
    if value is None:
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value) if value.is_integer() else None
    value = str(value).strip()
    if not value:
        return None
    try:
        parsed = float(value.replace(",", "."))
    except ValueError:
        return None
    return int(parsed) if parsed.is_integer() else None

def normalize_room_filters(rooms):
    if not rooms:
        return []
    if isinstance(rooms, str):
        rooms = rooms.strip().strip("[]{}")
        rooms = [part.strip().strip('"\'') for part in rooms.split(",")]
    elif not isinstance(rooms, (list, tuple, set)):
        rooms = [rooms]
    normalized = []
    for room in rooms:
        room_value = normalize_room_value(room)
        if room_value is not None:
            normalized.append(room_value)
    return sorted(set(normalized))

def format_query_value(value):
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value)

def first_dict(value):
    if isinstance(value, dict):
        return value
    if isinstance(value, list):
        return next((item for item in value if isinstance(item, dict)), {})
    return {}

def extract_field(text, label):
    patterns = {
        "rooms": [r"Istabas:\s*(\d+)"],
        "area": [r"(?<![a-zA-ZāčēģīķļņšūžĀČĒĢĪĶĻŅŠŪŽ])Platība:\s*(\d+(?:[.,]\d+)?)\s*m[²2]"],
        "price": [
            r"Cena:\s*([\d\s.,]+)\s*€",
            r"cena\s+([\d\s]+)\s*€",
            r"(\d[\d\s]*)\s*€",
        ],
        "floor": [r"Stāvs:\s*([^\s]+)", r"Stāvu skaits:\s*(\d+)"],
        "street": [r"Iela:\s*(.+?)\s+(?:Istabas:|Platība:|Stāvs:|Stāvu skaits:|Sērija:|Mājas tips:|Ērtības:|Cena:|Zemes platība:)"],
    }
    for pattern in patterns.get(label, []):
        match = re.search(pattern, text, re.IGNORECASE)
        if match:
            return match.group(1).strip()
    return None

def fetch_listing_details(url):
    headers = {"User-Agent": "Mozilla/5.0", "Accept-Language": "lv,en;q=0.9"}
    response = source_get(url, headers=headers, timeout=30)
    response.raise_for_status()
    html = response.text

    image_url = None
    og_image = re.search(r'<meta[^>]+property=["\']og:image["\'][^>]+content=["\']([^"\']+)["\']', html, re.IGNORECASE)
    if not og_image:
        og_image = re.search(r'<meta[^>]+content=["\']([^"\']+)["\'][^>]+property=["\']og:image["\']', html, re.IGNORECASE)
    if og_image:
        image_url = og_image.group(1).strip()
    if not image_url:
        ss_image = re.search(r'src="(https://im\.ss\.lv/[^"]+\.(?:jpg|jpeg|png|webp))"', html, re.IGNORECASE)
        if ss_image:
            image_url = ss_image.group(1).strip()
    if not image_url:
        any_image = re.search(r'<img[^>]+src=["\']([^"\']+\.(?:jpg|jpeg|png|webp))["\']', html, re.IGNORECASE)
        if any_image:
            candidate = any_image.group(1).strip()
            if candidate.startswith('http'):
                image_url = candidate

    title_match = re.search(r"<title>(.*?)</title>", html, re.IGNORECASE | re.DOTALL)
    title = re.sub(r"\s+", " ", title_match.group(1)).strip() if title_match else url
    text = re.sub(r"<[^>]+>", " ", html)
    text = re.sub(r"&nbsp;|&#160;", " ", text)
    text = re.sub(r"\s+", " ", text).strip()
    rooms_raw = extract_field(text, "rooms")
    area_raw = extract_field(text, "area")
    price_raw = extract_field(text, "price")
    structured_area = any(section in url for section in ("/plots-and-lands/", "/offices/", "/premises/"))
    if structured_area:
        def cell(field_id):
            match = re.search(r'<td\b[^>]*\bid="' + field_id + r'"[^>]*>(.*?)</td>', html, re.S | re.I)
            return re.sub(r'<[^>]*>|&nbsp;|&#160;', ' ', match.group(1)).strip() if match else ''
        size = re.fullmatch(r'([\d\s]+(?:[.,]\d+)?)\s*(m²|m2|ha)', cell('tdo_3'), re.I)
        area_raw = None
        if size:
            amount = float(''.join(size[1].split()).replace(',', '.'))
            area_raw = str(amount * (10000 if size[2].lower() == 'ha' else 1))
        price = re.match(r'([\d\s]+)(?:[.,]\d{1,2})?\s*€', cell('tdo_8'))
        price_raw = price[1] if price else None
    floor_raw = extract_field(text, "floor")
    street_raw = extract_field(text, "street")
    if street_raw:
        street_raw = re.sub(r'\s*\[?\s*Karte\s*\]?\s*$', '', street_raw).strip()
    if not rooms_raw:
        word_to_num = {
            "vienistabu": "1", "divistabu": "2", "trīsistabu": "3",
            "četristabu": "4", "piecīstabu": "5", "sešistabu": "6",
            "1-istabu": "1", "2-istabu": "2", "3-istabu": "3",
            "4-istabu": "4", "5-istabu": "5", "6-istabu": "6",
        }
        search_text = (title + " " + text).lower()
        for word, num in word_to_num.items():
            if word in search_text:
                rooms_raw = num
                break
        if not rooms_raw:
            title_rooms = re.search(r'(\d+)\s*-?\s*istabu', search_text, re.IGNORECASE)
            if title_rooms:
                rooms_raw = title_rooms.group(1)
    if not price_raw and not structured_area:
        title_price = re.search(r'(\d[\d\s]*)\s*€', title)
        if title_price:
            price_raw = title_price.group(1)
    return {
        "title": title,
        "rooms": int(rooms_raw) if rooms_raw and str(rooms_raw).strip().isdigit() else None,
        "area": float(area_raw.replace(",", ".")) if area_raw else None,
        "price": normalize_int(price_raw),
        "floor": floor_raw,
        "street": street_raw,
        "city_name": "",
        "url": url,
        "image_url": image_url,
    }

def format_price(price):
    if price is None:
        return "Nav"
    return f"€{price:,}".replace(",", " ")

def format_area(area):
    if area is None:
        return "Nav"
    if float(area).is_integer():
        return f"{int(area)} m²"
    return f"{area:.1f} m²"

def format_price_per_sqm(price, area):
    if price is None or area is None or area == 0:
        return "Nav"
    ppm = round(price / area)
    return f"€{ppm:,}/m²".replace(",", " ")

def fetch_feeds(districts, feeds_dict):
    listings = {}
    for district in districts:
        feed_url = feeds_dict.get(district)
        if not feed_url:
            logging.info(f"No feed for district: {district} — skipping")
            continue
        logging.info(f"Checking SS.lv feed: {feed_url}")
        if any(section in feed_url for section in ("/offices/", "/premises/")):
            try:
                response = source_get(feed_url, timeout=10)
                response.raise_for_status()
                feed = feedparser.parse(response.content)
            except requests.RequestException as error:
                logging.warning("SS.lv commercial feed unavailable: %s (%s)", feed_url, error)
                continue
        else:
            feed = feedparser.parse(feed_url)
            pause_after_source_request()
        district_listings = []
        for entry in feed.entries:
            item_id = entry.get("id") or entry.get("link") or entry.get("title")
            link = entry.get("link", "")
            if not item_id:
                continue
            try:
                details = fetch_listing_details(link)
                details["item_id"] = "ss_" + item_id
                details["source"] = "SS.lv"
                district_listings.append(details)
            except Exception as e:
                logging.error(f"Failed to parse {link}: {e}")
        listings[district] = district_listings
    return listings

def fetch_ss_full_page(districts, feeds_dict, user_rooms=None, min_price=None, max_price=None, min_area=None, max_area=None):
    """Scrape SS.lv search pages with filters, visiting each listing page for full details."""
    listings = {}
    headers = {"User-Agent": "Mozilla/5.0", "Accept-Language": "lv,en;q=0.9"}

    for district in districts:
        feed_url = feeds_dict.get(district)
        if not feed_url:
            continue

        base_url = feed_url.replace("/rss/", "/")

        # SS.lv still gets locally filtered below; these params reduce page volume when accepted.
        params = []
        if min_price:
            params.append(("topt[8][min]", format_query_value(min_price)))
        if max_price:
            params.append(("topt[8][max]", format_query_value(max_price)))
        if min_area:
            params.append(("topt[3][min]", format_query_value(min_area)))
        if max_area:
            params.append(("topt[3][max]", format_query_value(max_area)))
        if user_rooms:
            params.append(("topt[1][min]", min(user_rooms)))
            params.append(("topt[1][max]", max(user_rooms)))

        # Land search units vary by listing; compare normalized square metres locally.
        query_string = "" if "/plots-and-lands/" in feed_url else urlencode(params)
        district_listings = []
        district_seen_paths = set()
        page = 1

        while page <= SS_FULL_SCAN_MAX_PAGES:
            try:
                if page == 1:
                    paginated_url = f"{base_url}?{query_string}" if query_string else base_url
                else:
                    paginated_url = f"{base_url}page{page}.html?{query_string}" if query_string else f"{base_url}page{page}.html"

                logging.info(f"Scraping SS.lv page: {paginated_url}")
                response = source_get(paginated_url, headers=headers, timeout=30)
                response.raise_for_status()
                html = response.text

                # Extract listing URLs
                links = re.findall(r'href="(/msg/lv/[^"]+\.html)"', html)
                links = list(dict.fromkeys(links))  # deduplicate
                new_links = [path for path in links if path not in district_seen_paths]

                if not new_links:
                    break
                district_seen_paths.update(new_links)

                for path in new_links:
                    url = f"https://www.ss.lv{path}"
                    try:
                        details = fetch_listing_details(url)
                        details["item_id"] = "ss_" + url
                        details["source"] = "SS.lv"
                        district_listings.append(details)
                    except Exception as e:
                        logging.error(f"Failed to parse {url}: {e}")

                page += 1

            except Exception as e:
                logging.error(f"Failed to scrape SS.lv page: {e}")
                break

        if page > SS_FULL_SCAN_MAX_PAGES:
            logging.info(f"Stopped SS.lv full scan for {district} after {SS_FULL_SCAN_MAX_PAGES} pages")

        listings[district] = district_listings
        logging.info(f"SS.lv full scan fetched {len(district_listings)} listings for {district}")

    return listings

def fetch_city24_listings(districts, category, intent, max_pages=CITY24_LATEST_MAX_PAGES):
    if category == "land" and intent != "buy":
        return {}
    unit_type = {"land": "Land", "apartment": "Apartment", "house": "House", "commercial": "Commercial"}.get(category)
    if unit_type is None:
        return {}
    ts_type = "sale" if intent == "buy" else "rent"
    listing_type = {"land": "land-lots", "apartment": "apartments", "house": "houses", "commercial": "commercials"}[category]
    listing_intent = "sale" if intent == "buy" else "rent"
    all_listings = {}

    for district in districts:
        mapping = CITY24_DISTRICT_MAP.get(district)
        if not mapping:
            continue

        city_id = mapping["city"]
        district_id = mapping.get("district")

        district_listings = []
        seen_item_ids = set()

        try:
            url = "https://api.city24.lv/lv_LV/search/realties"
            headers = {"User-Agent": "Mozilla/5.0", "Accept": "application/json"}
            for page in range(1, max_pages + 1):
                params = {
                    "address[cc]": 2,
                    "address[city][]": city_id,
                    "tsType": ts_type,
                    "unitType": unit_type,
                    "adReach": 1,
                    "itemsPerPage": 50,
                    "page": page,
                }
                if district_id:
                    params["address[district][]"] = district_id

                response = source_get(url, params=params, headers=headers, timeout=30)
                response.raise_for_status()
                data = response.json()
                if isinstance(data, dict):
                    data = data.get("items") or data.get("data") or data.get("results") or []
                if not isinstance(data, list):
                    logging.error(f"City24 returned unexpected payload for {district}: {type(data).__name__}")
                    break
                if not data:
                    break

                for item in data:
                    if not isinstance(item, dict):
                        logging.info(f"Skipping City24 non-object item for {district}: {type(item).__name__}")
                        continue
                    item_id = "city24_" + str(item.get("id", ""))
                    if item_id in seen_item_ids:
                        continue
                    seen_item_ids.add(item_id)
                    friendly_id = item.get("friendly_id", "")
                    price_raw = item.get("price")
                    rooms = item.get("room_count")
                    area = item.get("property_size")
                    if category == "commercial":
                        expected_transaction = "/transaction_types/1" if intent == "buy" else "/transaction_types/2"
                        if item.get("unit_type") != "Commercial" or item.get("transaction_type") != expected_transaction:
                            continue
                        area = normalize_float(area)
                        price_raw = normalize_float(price_raw)
                        if not area or area <= 0 or not price_raw or price_raw <= 0 or not friendly_id:
                            continue
                        rooms = None
                    if category == "land":
                        if (item.get("unit_type") != "Land" or item.get("transaction_type") != "/transaction_types/1"
                                or str(item.get("lot_size_unit_id")) != "1" or not friendly_id or not item.get("id")):
                            continue
                        area = normalize_float(item.get("lot_size"))
                        price_raw = normalize_float(price_raw)
                        if not area or area <= 0 or not price_raw or price_raw <= 0:
                            continue
                    addr = first_dict(item.get("address"))
                    street_name_raw = addr.get("street_name") or ""
                    house_number = addr.get("house_number", "") if addr.get("export_house_number") else ""
                    apartment_number = addr.get("apartment_number", "") if addr.get("export_apartment_number") else ""
                    city_name_raw = addr.get("city_name", "")
                    county_name_raw = addr.get("county_name") or city_name_raw
                    attrs = first_dict(item.get("attributes"))
                    floor = attrs.get("FLOOR")
                    total_floors = attrs.get("TOTAL_FLOORS")
                    floor_str = f"{floor}/{total_floors}" if floor and total_floors else (str(floor) if floor else None)

                    full_address = street_name_raw
                    if house_number:
                        full_address += f" {house_number}"
                    if apartment_number:
                        full_address += f"-{apartment_number}"

                    county_slug = slugify(county_name_raw)
                    city_slug = slugify(city_name_raw)
                    street_slug = slugify(street_name_raw)
                    parts = [county_slug]
                    if city_slug and city_slug != county_slug:
                        parts.append(city_slug)
                    if street_slug:
                        parts.append(street_slug)
                    address_slug = re.sub(r'-+', '-', "-".join(filter(None, parts))).strip('-')
                    listing_url = f"https://www.city24.lv/real-estate/{listing_type}-for-{listing_intent}/{address_slug}/{friendly_id}?i=0"

                    main_image = first_dict(item.get("main_image"))
                    image_url = None
                    raw_url = main_image.get("url") or main_image.get("large_url")
                    if raw_url:
                        image_url = raw_url.replace("{fmt:em}", "24")

                    district_listings.append({
                        "item_id": item_id,
                        "title": f"City24.lv — {full_address}, {city_name_raw}",
                        "city_name": city_name_raw,
                        "rooms": rooms,
                        "area": float(area) if area else None,
                        "price": int(float(price_raw)) if price_raw else None,
                        "floor": floor_str,
                        "street": full_address,
                        "url": listing_url,
                        "source": "City24.lv",
                        "image_url": image_url,
                    })
                if len(data) < 50:
                    break
            all_listings[district] = district_listings
            logging.info(f"City24 fetched {len(district_listings)} listings for {district}")
        except Exception as e:
            logging.error(f"City24 fetch failed for {district}: {e}")

    return all_listings

def get_feeds(category, intent):
    if category == 'land':
        return {k: url.replace('/flats/', '/plots-and-lands/') for k, url in APARTMENT_BUY_FEEDS.items()} if intent == 'buy' else {}
    if category == 'house':
        return HOUSE_BUY_FEEDS if intent == 'buy' else HOUSE_RENT_FEEDS
    return APARTMENT_BUY_FEEDS if intent == 'buy' else APARTMENT_RENT_FEEDS

def normalize_district_filters(districts):
    if not districts:
        return []
    if isinstance(districts, str):
        districts = districts.strip().strip("[]{}")
        districts = [part.strip().strip('"\'') for part in districts.split(",")]
    elif not isinstance(districts, (list, tuple, set)):
        districts = [districts]
    return [str(district).strip() for district in districts if str(district).strip()]

def record_skip(skip_counts, reason, message):
    skip_counts[reason] = skip_counts.get(reason, 0) + 1
    if LOG_SKIPS:
        logging.info(message)

def log_skip_summary(district, skip_counts):
    if LOG_SKIPS or not skip_counts:
        return
    total = sum(skip_counts.values())
    details = ", ".join(f"{reason}={count}" for reason, count in sorted(skip_counts.items()))
    logging.info(f"{district}: skipped {total} listings ({details})")

def fetch_ss_auto_sales(group, max_pages=1):
    if not re.fullmatch(r"[a-z0-9-]{1,40}(?:/[a-z0-9-]{1,40})?", group):
        return []
    base = f"/lv/transport/cars/{group}/sell/"
    make, _, model = group.partition("/")
    listings = {}
    for page in range(1, max(1, max_pages) + 1):
        path = base if page == 1 else f"{base}page{page}.html"
        try:
            response = source_get("https://www.ss.lv" + path, timeout=10)
            response.raise_for_status()
        except requests.RequestException:
            if page == 1:
                raise
            logging.warning("SS.lv auto pagination stopped at %s", path)
            break
        for item in parse_sales(response.text, make, model or None):
            listings.setdefault(item["item_id"], item)
        if f'href="{base}page{page + 1}.html"' not in response.text:
            break
    return list(listings.values())


def fetch_ss_latest_for_district(category, intent, district):
    if category == "auto":
        return fetch_ss_auto_sales(district)
    if category == "commercial":
        template = APARTMENT_BUY_FEEDS.get(district)
        if not template:
            return []
        if intent == "rent":
            template = template.replace("/sell/", "/hand_over/")
        listings = {}
        def load_section(section):
            url = template.replace("/flats/", f"/{section}/")
            return fetch_feeds([district], {district: url}).get(district, [])
        with ThreadPoolExecutor(max_workers=4) as executor:
            for section_listings in executor.map(load_section, SS_COMMERCIAL_SECTIONS):
                for listing in section_listings:
                    listings.setdefault(listing["item_id"], listing)
        return list(listings.values())
    feeds = get_feeds(category, intent)
    return fetch_feeds([district], feeds).get(district, [])

def fetch_city24_latest_for_district(category, intent, district):
    if category == "auto":
        return []
    return fetch_city24_listings([district], category, intent, max_pages=CITY24_LATEST_MAX_PAGES).get(district, [])

def auto_matches(listing, filters):
    if not matches_auto(listing, filters):
        return False
    if not filters.get("engine") and not filters.get("transmission"):
        return True
    if "specs" not in listing:
        try:
            response = source_get(listing["url"], timeout=8)
            response.raise_for_status()
            listing["specs"] = read_specs(response.text)
        except requests.RequestException:
            logging.warning("Unable to load auto details for %s", listing["url"])
            return False
    return matches_auto(listing, filters, listing["specs"])

def listing_groups(user):
    if user.get("category") == "auto":
        filters = user.get("auto_filters")
        make = filters.get("make") if isinstance(filters, dict) else None
        if not isinstance(make, str) or not re.fullmatch(r"[a-z0-9-]{1,40}", make):
            return []
        model = filters.get("model_slug")
        if model is not None:
            return [f"{make}/{model}"] if isinstance(model, str) and re.fullmatch(r"[a-z0-9-]{1,40}", model) else []
        return [make]
    return normalize_district_filters(user.get("districts", []))

def build_latest_fetch_keys(users):
    keys = set()
    for user in users:
        category = user.get("category", "apartment")
        intent = user.get("intent", "buy")
        for district in listing_groups(user):
            keys.add((category, intent, district))
    return sorted(keys)

def fetch_shared_latest_listings(users):
    cache = {}
    keys = build_latest_fetch_keys(users)
    started = time.monotonic()
    logging.info(f"Fetching shared latest listings for {len(keys)} category/intent/district groups")

    for category, intent, district in keys:
        ss_key = ("ss", category, intent, district)
        city24_key = ("city24", category, intent, district)

        try:
            cache[ss_key] = fetch_ss_latest_for_district(category, intent, district)
        except Exception as e:
            logging.error(f"Shared SS.lv fetch failed for {category}/{intent}/{district}: {e}")
            cache[ss_key] = []

        try:
            cache[city24_key] = fetch_city24_latest_for_district(category, intent, district)
        except Exception as e:
            logging.error(f"Shared City24 fetch failed for {category}/{intent}/{district}: {e}")
            cache[city24_key] = []

        logging.info(
            f"Shared fetch {category}/{intent}/{district}: "
            f"ss={len(cache[ss_key])}, city24={len(cache[city24_key])}"
        )

    elapsed = time.monotonic() - started
    listing_count = sum(len(listings) for listings in cache.values())
    logging.info(f"Shared latest fetch complete in {elapsed:.1f}s with {listing_count} raw listings")
    return cache

def listings_for_user_from_cache(user, cache):
    category = user.get("category", "apartment")
    intent = user.get("intent", "buy")
    listings_by_district = {}
    for district in listing_groups(user):
        listings_by_district[district] = (
            list(cache.get(("ss", category, intent, district), []))
            + list(cache.get(("city24", category, intent, district), []))
        )
    return listings_by_district

def merge_listings_by_district(districts, *source_maps):
    merged = {}
    for district in districts:
        combined = []
        for source_map in source_maps:
            combined.extend(source_map.get(district, []))
        merged[district] = combined
    return merged

def is_internal_request_authorized():
    if not RUN_FOR_USER_API_KEY:
        logging.error("RUN_FOR_USER_API_KEY is not set; /run-for-user is disabled")
        return False
    auth_header = request.headers.get("Authorization", "")
    bearer_token = auth_header.removeprefix("Bearer ").strip()
    api_key = (
        request.headers.get("X-Internal-Api-Key")
        or request.headers.get("X-Api-Key")
        or ""
    ).strip()
    return any(
        hmac.compare_digest(RUN_FOR_USER_API_KEY, token)
        for token in (bearer_token, api_key)
        if token
    )

def reserve_manual_scan(chat_id):
    now = time.monotonic()
    with manual_scan_lock:
        if chat_id in manual_scans_running:
            return False, "scan already running"

        last_started = manual_scan_last_started.get(chat_id)
        if (
            last_started is not None
            and now - last_started < MANUAL_SCAN_COOLDOWN_SECONDS
        ):
            remaining = int(MANUAL_SCAN_COOLDOWN_SECONDS - (now - last_started))
            return False, f"scan cooldown active for {remaining} seconds"

        manual_scans_running.add(chat_id)
        manual_scan_last_started[chat_id] = now
        return True, ""

def release_manual_scan(chat_id):
    with manual_scan_lock:
        manual_scans_running.discard(chat_id)

def run_manual_scan(user):
    chat_id = user.get("chat_id")
    acquired = False
    try:
        logging.info(f"Manual full scan waiting for scan slot: {chat_id}")
        scan_semaphore.acquire()
        acquired = True
        process_user(user, full_scan=True)
    finally:
        if acquired:
            scan_semaphore.release()
        if chat_id:
            release_manual_scan(chat_id)

def get_bearer_token():
    auth_header = request.headers.get("Authorization", "")
    if not auth_header.startswith("Bearer "):
        return ""
    return auth_header.removeprefix("Bearer ").strip()

def get_auth_user_from_token(access_token):
    response = requests.get(
        f"{SUPABASE_URL}/auth/v1/user",
        headers={
            "apikey": SUPABASE_KEY,
            "Authorization": f"Bearer {access_token}",
        },
        timeout=30,
    )
    if response.status_code != 200:
        logging.warning(f"Account delete auth check failed: {response.status_code} {response.text}")
        return None
    return response.json()

def delete_auth_user(auth_user_id):
    response = requests.delete(
        f"{SUPABASE_URL}/auth/v1/admin/users/{auth_user_id}",
        headers={
            "apikey": SUPABASE_SERVICE_KEY,
            "Authorization": f"Bearer {SUPABASE_SERVICE_KEY}",
        },
        timeout=30,
    )
    if response.status_code not in (200, 204):
        raise RuntimeError(f"Auth user delete failed: {response.status_code} {response.text}")

def process_user(user, full_scan=False, source_listings_by_district=None):
    chat_id = user["chat_id"]
    min_price = normalize_filter_int(user.get("min_price"), 0)
    max_price = normalize_filter_int(user.get("max_price"), 9999999)
    min_area = normalize_filter_float(user.get("min_area"), 0)
    max_area = normalize_filter_float(user.get("max_area"), 9999)
    user_rooms = normalize_room_filters(user.get("rooms"))
    user_districts = listing_groups(user)
    category = user.get("category", "apartment")
    intent = user.get("intent", "buy")
    channel = user.get("channel", "telegram")
    email = user.get("email", "")

    if source_listings_by_district is None:
        feeds = get_feeds(category, intent)
        if category == "auto":
            pages = SS_FULL_SCAN_MAX_PAGES if full_scan and channel != "telegram" else 1
            ss_listings = {group: fetch_ss_auto_sales(group, pages) for group in user_districts}
        elif category == "commercial":
            ss_listings = {district: fetch_ss_latest_for_district(category, intent, district) for district in user_districts}
        elif full_scan:
            logging.info(f"Full page scan for {chat_id}")
            ss_listings = fetch_ss_full_page(
                set(user_districts), feeds,
                user_rooms=user_rooms,
                min_price=min_price,
                max_price=max_price,
                min_area=min_area,
                max_area=max_area,
            )
        else:
            ss_listings = fetch_feeds(set(user_districts), feeds)

        city24_listings = {} if category == "auto" else fetch_city24_listings(user_districts, category, intent)
        source_listings_by_district = merge_listings_by_district(user_districts, ss_listings, city24_listings)

    seen = load_seen_for_user(chat_id)
    new_seen = set()
    matches = []

    for district in user_districts:
        combined = list(source_listings_by_district.get(district, []))
        skip_counts = {}
        logging.info(f"{district}: combined listings before filtering: {len(combined)}")
        for listing in combined:
            item_id = listing.get("item_id")
            if not item_id:
                record_skip(skip_counts, "missing_item_id", f"SKIP missing item_id: {listing.get('url')}")
                continue
            if item_id in seen:
                record_skip(skip_counts, "already_seen", f"SKIP already seen: {item_id}")
                continue
            price = normalize_int(listing.get("price"))
            rooms = normalize_room_value(listing.get("rooms"))
            area = normalize_float(listing.get("area"))

            if price is None:
                record_skip(skip_counts, "missing_price", f"SKIP missing price: {listing.get('url')}")
                continue
            if user_rooms and rooms is not None and rooms not in user_rooms:
                record_skip(skip_counts, "rooms_mismatch", f"SKIP rooms mismatch: rooms={rooms}, wanted={user_rooms}, url={listing.get('url')}")
                continue
            if not (min_price <= price <= max_price):
                record_skip(skip_counts, "price_mismatch", f"SKIP price mismatch: price={price}, wanted={min_price}-{max_price}, url={listing.get('url')}")
                continue
            if category == "auto" and not auto_matches(listing, user.get("auto_filters") or {}):
                continue
            if category == "land" and (area is None or (
                listing.get("source") != "City24.lv" and "/plots-and-lands/" not in listing.get("url", "")
            )):
                continue
            if category == "commercial" and (area is None or area <= 0 or price <= 0):
                continue
            if area is not None and not (min_area <= area <= max_area):
                record_skip(skip_counts, "area_mismatch", f"SKIP area mismatch: area={area}, wanted={min_area}-{max_area}, url={listing.get('url')}")
                continue

            listing["price"] = price
            listing["rooms"] = rooms
            listing["area"] = area
            logging.info(f"MATCH: price={price}, rooms={rooms}, area={area}, url={listing.get('url')}")
            matches.append(listing)
            new_seen.add(item_id)
        log_skip_summary(district, skip_counts)

    if matches:
        category_lv = CATEGORY_NAMES.get(category, "sludinājumi")
        intent_lv = "pārdošanā" if intent == "buy" else "īrei"
        icon = CATEGORY_ICONS.get(category, "🏠")
        district_names = ", ".join([DISTRICT_NAMES.get(d, d) for d in user_districts])
        if category == "auto":
            auto = user["auto_filters"]
            district_names = " ".join(part for part in (auto["make"].replace("-", " ").title(), auto.get("model")) if isinstance(part, str) and part)

        if channel == "email" and email:
            current = (
                supabase_admin.table("users").select("id")
                .eq("id", user["id"]).eq("channel", "email").eq("active", True).execute()
            )
            if not current.data:
                logging.info("Email alert was deactivated before delivery")
                return
            subject = f"{district_names or category_lv}: {'1 jauns sludinājums' if len(matches) == 1 else f'{len(matches)} jauni sludinājumi'}"
            save_listings_to_db(user, matches, district_names, required=True)
            unsubscribe_url = email_unsubscribe_url(user["id"])
            results_url = unsubscribe_url.replace("/unsubscribe#", "/results#")
            html = build_email_html(matches, category, intent, district_names, unsubscribe_url, results_url)
            send_email_message(email, subject, html)

        elif channel == "push":
            push_token = user.get("push_token")
            save_listings_to_db(user, matches, district_names)
            send_push_notification(
                push_token,
                f"{len(matches)} jauni sludinājumi",
                f"{clean_text(matches[0].get('street') or category_lv)} — {format_price(matches[0].get('price'))}",
                chat_id,
            )

        else:
            message = f"🏠 Jauni {category_lv} {intent_lv}\n"
            message += f"📍 {district_names}\n\n"
            for i, match in enumerate(matches, start=1):
                rooms_str = clean_text(match['rooms']) if match['rooms'] is not None else "Nav"
                source = match.get('source', 'SS.lv')
                source_badge = "City24" if source == "City24.lv" else "SS.lv"
                address = clean_text(match.get('street') or 'Nav')
                city_name = clean_text(match.get('city_name', '')) if source == "City24.lv" else ""
                heading = f"{address}, {city_name} [{source_badge}]" if city_name else f"{address} [{source_badge}]"
                price = match.get('price')
                area = match.get('area')
                room_line = f"• Istabas: {rooms_str}\n" if category in RESIDENTIAL_CATEGORIES else ""
                floor_line = f"• Stāvs: {clean_text(match.get('floor') or 'Nav')}\n" if category in RESIDENTIAL_CATEGORIES else ""
                property_lines = "" if category == "auto" else (
                    f"• Cena/m²: {format_price_per_sqm(price, area)}\n"
                    f"{room_line}• Platība: {format_area(area)}\n{floor_line}"
                )
                message += (
                    f"{i}. {icon} {heading}\n"
                    f"• Cena: {format_price(price)}\n"
                    f"{property_lines}"
                    f"• Skatīt sludinājumu: {clean_text(match.get('url'))}\n\n"
                )
            send_telegram_message(chat_id, message.strip())

        logging.info(f"Sent {len(matches)} matches to {chat_id} via {channel}")
    else:
        logging.info(f"No matches for {chat_id}")

    save_seen_for_user(chat_id, new_seen)

def process_users_shared_latest(users):
    cache = fetch_shared_latest_listings(users)
    for user in users:
        listings_by_district = listings_for_user_from_cache(user, cache)
        process_user(user, source_listings_by_district=listings_by_district)

def run():
    run_started = time.monotonic()
    if not scan_semaphore.acquire(blocking=False):
        logging.warning("Monitor run skipped because scan concurrency limit is reached")
        return

    logging.info("Starting monitor run...")
    try:
        result = supabase_admin.table("users").select("*").eq("active", True).execute()
        users = result.data
        logging.info(f"Found {len(users)} active users")
        if not users:
            return

        if RUN_FULL_SS_SCAN:
            logging.info("RUN_FULL_SS_SCAN enabled; running per-user full scans")
            for user in users:
                process_user(user, full_scan=True)
        else:
            process_users_shared_latest(users)
    finally:
        scan_semaphore.release()
        logging.info(f"Run complete in {time.monotonic() - run_started:.1f}s.")

@flask_app.route("/run-for-user", methods=["POST"])
def run_for_user():
    if not is_internal_request_authorized():
        return jsonify({"error": "unauthorized"}), 401
    data = request.get_json(silent=True) or {}
    chat_id = data.get("chat_id")
    if not chat_id:
        return jsonify({"error": "chat_id required"}), 400
    allowed, reason = reserve_manual_scan(chat_id)
    if not allowed:
        logging.info(f"Manual scan rejected for {chat_id}: {reason}")
        status_code = 409 if "running" in reason else 429
        return jsonify({"error": reason}), status_code

    try:
        result = supabase_admin.table("users").select("*").eq("chat_id", chat_id).eq("active", True).execute()
    except Exception as e:
        release_manual_scan(chat_id)
        logging.error(f"Manual scan user lookup failed for {chat_id}: {e}")
        return jsonify({"error": "failed to start scan"}), 500

    if not result.data:
        release_manual_scan(chat_id)
        logging.info(f"Manual scan requested for missing or inactive chat_id: {chat_id}")
        return jsonify({"success": True}), 202

    user = result.data[0]
    threading.Thread(target=run_manual_scan, args=(user,), daemon=True).start()
    logging.info(f"Triggered full scan for user {chat_id}")
    return jsonify({"success": True}), 202

@flask_app.route("/delete-account", methods=["POST"])
def delete_account():
    access_token = get_bearer_token()
    if not access_token:
        return jsonify({"error": "unauthorized"}), 401

    auth_user = get_auth_user_from_token(access_token)
    auth_user_id = auth_user.get("id") if auth_user else None
    if not auth_user_id:
        return jsonify({"error": "unauthorized"}), 401

    if not SUPABASE_SERVICE_KEY or SUPABASE_SERVICE_KEY == SUPABASE_KEY:
        logging.error("SUPABASE_SERVICE_KEY is not configured; cannot delete auth users")
        return jsonify({"error": "account deletion is not configured"}), 500

    try:
        user_rows = (
            supabase_admin
            .table("users")
            .select("chat_id")
            .eq("auth_user_id", auth_user_id)
            .execute()
            .data
            or []
        )
        chat_ids = [row.get("chat_id") for row in user_rows if row.get("chat_id")]

        supabase_admin.table("listings").delete().eq("auth_user_id", auth_user_id).execute()
        for chat_id in chat_ids:
            supabase_admin.table("seen_listings").delete().eq("chat_id", chat_id).execute()
        supabase_admin.table("users").delete().eq("auth_user_id", auth_user_id).execute()

        delete_auth_user(auth_user_id)
    except Exception as e:
        logging.error(f"Failed to delete account for auth user {auth_user_id}: {e}")
        return jsonify({"error": "failed to delete account"}), 500

    logging.info(f"Deleted account for auth user {auth_user_id}")
    return jsonify({"success": True})

@flask_app.route("/health", methods=["GET"])
def health():
    return jsonify({"status": "ok"})

@flask_app.route("/browse-listings", methods=["POST"])
def browse_listings():
    if not is_internal_request_authorized():
        return jsonify({"error": "Unauthorized"}), 401
    filters = request.get_json(silent=True)
    if not isinstance(filters, dict):
        return jsonify({"error": "Invalid filters"}), 400
    category = filters.get("category", "apartment")
    intent = filters.get("intent", "buy")
    districts = filters.get("districts", [])
    rooms = filters.get("rooms", [])
    auto = category == "auto"
    if auto:
        if not isinstance(filters.get("auto_filters"), dict) or intent != "buy" or rooms != []:
            return jsonify({"error": "Invalid auto filters"}), 400
        districts = listing_groups(filters)
    if (category not in ("apartment", "house", "land", "commercial", "auto") or intent not in ("buy", "rent")
            or (category == "land" and intent != "buy")
            or (category in ("land", "commercial") and rooms != [])
            or not isinstance(districts, list) or not 1 <= len(districts) <= 3
            or (not auto and any(not isinstance(d, str) or d not in DISTRICT_NAMES for d in districts))
            or not isinstance(rooms, list)
            or any(type(r) is not int or r < 1 or r > 6 for r in rooms)):
        return jsonify({"error": "Invalid filters; select up to three districts"}), 400
    bounds = {}
    for field, default in (("min_price", 0), ("max_price", 10000000),
                           ("min_area", 0), ("max_area", 10000)):
        value = filters.get(field, default)
        if type(value) not in (int, float) or not 0 <= value <= 2147483647:
            return jsonify({"error": "Invalid range"}), 400
        bounds[field] = value
    if bounds["min_price"] > bounds["max_price"] or bounds["min_area"] > bounds["max_area"]:
        return jsonify({"error": "Invalid range"}), 400
    if not scan_semaphore.acquire(blocking=False):
        return jsonify({"error": "Search is busy. Please try again."}), 503
    try:
        results = {}
        for district in dict.fromkeys(districts):
            key = (category, intent, district)
            with guest_source_lock:
                cached = guest_source_cache.get(key)
            if cached and time.monotonic() - cached[0] < 300:
                listings = cached[1]
            else:
                listings = (fetch_ss_latest_for_district(category, intent, district)
                            + fetch_city24_latest_for_district(category, intent, district))
                with guest_source_lock:
                    if len(guest_source_cache) >= 128:
                        guest_source_cache.pop(next(iter(guest_source_cache)))
                    guest_source_cache[key] = (time.monotonic(), listings)
            for listing in listings:
                price = normalize_int(listing.get("price"))
                area = normalize_float(listing.get("area"))
                room = normalize_room_value(listing.get("rooms"))
                if price is None or not bounds["min_price"] <= price <= bounds["max_price"]:
                    continue
                if auto and not auto_matches(listing, filters["auto_filters"]):
                    continue
                if not auto and (area is None or not bounds["min_area"] <= area <= bounds["max_area"]):
                    continue
                if rooms and (room is None or not any(room >= 6 if r == 6 else room == r for r in rooms)):
                    continue
                item_id = listing.get("item_id") or listing.get("url")
                if not item_id:
                    continue
                # Explicit projection prevents account or delivery metadata entering guest responses.
                results[item_id] = {
                    "id": item_id, "title": listing.get("title", ""), "price": price,
                    "rooms": room, "area": area, "district": listing["title"] if auto else DISTRICT_NAMES[district],
                    "url": listing.get("url", ""), "image_url": listing.get("image_url"),
                    "source": listing.get("source", "SS.lv"),
                }
        listings = list(results.values())
        if category == "commercial" and len(listings) > 150:
            groups = {}
            for listing in listings:
                groups.setdefault((listing["district"], listing["source"]), []).append(listing)
            listings = [
                listing for batch in zip_longest(*groups.values())
                for listing in batch if listing is not None
            ]
        return jsonify({"listings": listings[:150]})
    except Exception:
        logging.exception("Guest listing search failed")
        return jsonify({"error": "Unable to search listings"}), 502
    finally:
        scan_semaphore.release()

if __name__ == "__main__":
    scheduler = BlockingScheduler()
    scheduler.add_job(run, 'interval', minutes=30, next_run_time=__import__('datetime').datetime.now())
    logging.info("Scheduler started — running every 30 minutes.")

    flask_thread = threading.Thread(
        target=lambda: flask_app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 8080)))
    )
    flask_thread.daemon = True
    flask_thread.start()

    scheduler.start()
