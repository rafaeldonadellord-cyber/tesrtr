#!/usr/bin/env python3
"""
PickScan FR v3 - scanner de "sharp money" sur Polymarket (données publiques, sans clé API).
Aucune dépendance : Python 3.9+ suffit.   Lancer :  py scanner.py
Dashboard : http://127.0.0.1:8000
Résultats = PAPER (mises fictives). Aucun argent réel n'est engagé par ce programme.

Nouveautés v2 :
  - chaque wallet reçoit un SCORE /100 calculé sur son historique (90 jours) :
      taux de réussite, réussite attendue d'après les cotes (=> "edge"), ROI, nb de paris,
      profit à vie, rang du mois. Les petits historiques sont pénalisés (prudence statistique).
  - chaque pick reçoit une CONFIANCE en % : qualité des wallets qui ont misé, taille de la mise
    par rapport à LEUR mise habituelle, nombre de wallets d'accord, désaccord éventuel, prix qui a déjà bougé.
  - le dashboard montre si la confiance "marche" : résultats par tranche de confiance.
  - les ordres limites (maker) des wallets sont maintenant pris en compte (taker_only=false).

Nouveautés v3 :
  - CLV (closing line value) : la cote est relevée jusqu'au coup d'envoi. Si nos picks battent
    régulièrement la cote de clôture, le signal est bon (mesurable bien avant d'avoir 100s de résultats).
  - notation des wallets sur leurs paris SPORT uniquement (vrais matchs, détectés via gameStartTime).
  - exclusion des faux sharps : teneurs de marché / arbitragistes (positions des deux côtés, marge minuscule)
    et wallets "jumeaux" (même personne ou copy-trading) comptés comme UN seul avis.
  - on ignore les matchs déjà commencés (cotes live).
"""
import base64, json, math, os, re, sqlite3, sys, statistics, time, threading, urllib.parse, urllib.request, urllib.error
from datetime import datetime, timezone
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer

CFG = dict(
    API="https://data-api.polymarket.com/v2",
    GAMMA="https://gamma-api.polymarket.com",
    SCAN_EVERY=int(os.getenv("SCAN_EVERY", "300")),   # secondes entre deux scans
    WALLET_REFRESH=6*3600, # re-sélection + re-notation des wallets
    TOP_WALLETS=150,       # taille du classement du mois récupéré
    CATEGORY="sports",
    LOOKBACK_H=36,         # on regarde les paris des X dernières heures
    # --- notation des wallets
    HISTORY_DAYS=90,       # historique utilisé pour noter un wallet
    HISTORY_PAGES=3,       # pages de 500 positions max par statut
    SHRINK=25,             # prudence : avec n paris, ROI et edge sont multipliés par n/(n+SHRINK)
    MIN_WALLET_SCORE=35,   # les wallets sous ce score ne sont pas suivis
    # --- faux sharps
    MAX_BOTH_SIDES=0.25,   # > 25% des matchs joués des DEUX côtés => teneur de marché / arbitragiste
    MM_MIN_N=150, MM_MAX_ROI=0.015,   # ou : énormément de paris avec une marge quasi nulle
    TWIN_JACCARD=0.5,      # 2 wallets qui partagent > 50% de leurs paris (même côté) = jumeaux
    TWIN_MIN_SHARED=10,    # ... et au moins 10 paris en commun
    # --- CLV
    CLV_MAX_GAP=2*3600,    # la dernière cote relevée doit dater de < 2h avant le coup d'envoi pour compter
    # --- détection des picks
    MIN_MAIN_STAKE=1000,   # mise principale minimum (USD) pour compter comme "conviction"
    MIN_SHARE=0.60,        # la mise principale doit faire >=60% de ce que le wallet a misé sur le match (anti-couverture)
    MIN_WALLETS=2,         # nb de wallets d'accord pour un pick
    SOLO_STAKE=20000,      # ou 1 seul wallet avec une très grosse mise
    PRICE_MIN=0.20, PRICE_MAX=0.85,   # fourchette de prix (cote 1.18 à 5.00)
    MAX_DRIFT=0.06,        # on rejette si le prix actuel est >6% au-dessus de l'entrée des wallets
    MIN_CONFIDENCE=0,      # n'enregistre que les picks >= ce % (0 = tout garder, pour mesurer ce qui marche)
    ALERT_CONFIDENCE=55,   # alerte Discord seulement au-dessus de ce %
    PAPER_STAKE=10.0,
    PORT=int(os.getenv("PORT", "8000")),
    HOST=os.getenv("PICKSCAN_HOST", "127.0.0.1"),     # 0.0.0.0 sur un serveur pour y accéder depuis l'extérieur
    PASSWORD=os.getenv("PICKSCAN_PASSWORD", ""),      # si défini : le dashboard demande ce mot de passe
    # --- apprentissage (amélioration continue)
    MODEL_MIN=50,          # nb de picks réglés avant que le modèle puisse s'activer
    MODEL_PRIOR=20,        # prudence : le modèle "pèse" comme 20 picks qui disent "le marché a raison"
    ALERT_EV=0.03,         # modèle actif : alerte si la value estimée >= +3 %
    WEBHOOK=os.getenv("DISCORD_WEBHOOK", ""),   # optionnel : alertes Discord
    DB=os.getenv("PICKSCAN_DB", "pickscan.db"), WEB=os.getenv("PICKSCAN_WEB", "web"),
)

try:
    from zoneinfo import ZoneInfo
    LOCAL_TZ = ZoneInfo(os.getenv("PICKSCAN_TZ", "Europe/Zurich"))
except Exception:
    LOCAL_TZ = None   # heure locale de la machine

# ---------------------------------------------------------------- réseau
import builtins
print = partial(builtins.print, flush=True)   # messages affichés tout de suite (logs GitHub en direct)
LAST_ERR = ""
DEADLINE = None                                    # heure limite du passage (GitHub) ; None = pas de limite
NET = dict(ok=0, limited=0, errors=0, waited=0.0)  # statistiques réseau affichées en fin de passage

def http_json(url, retries=3):
    """Réessaie seulement si ça vaut le coup (limite de débit, serveur surchargé, coupure réseau).
    Une requête refusée (4xx) n'est pas réessayée : avant, ça faisait perdre 30 s à chaque fois."""
    global LAST_ERR
    def nap(sec):
        if DEADLINE: sec = min(sec, max(DEADLINE - time.time(), 0))
        NET["waited"] += sec; time.sleep(sec)
    for i in range(retries):
        if DEADLINE and time.time() > DEADLINE: return None
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "pickscan/2.0", "Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=20) as r:
                out = json.loads(r.read().decode()); NET["ok"] += 1; return out
        except urllib.error.HTTPError as e:
            LAST_ERR = f"HTTP {e.code} sur {url[:150]}"
            if e.code in (429, 503):
                NET["limited"] += 1
                if NET["limited"] in (1, 10, 50, 200): print(f"  !! Polymarket limite les requêtes ({e.code}) - {NET['limited']} fois jusqu'ici")
                try: w = int(e.headers.get("Retry-After", "5"))
                except Exception: w = 5
                nap(min(max(w, 1), 30)); continue
            NET["errors"] += 1
            if 400 <= e.code < 500: return None
            nap(2 * (i + 1))
        except Exception as e:
            NET["errors"] += 1
            LAST_ERR = f"{type(e).__name__}: {e} sur {url[:150]}"
            nap(2 * (i + 1))
    return None

def get(path, **params):
    q = urllib.parse.urlencode({k: v for k, v in params.items() if v is not None})
    return http_json(f"{CFG['API']}{path}?{q}")

GAMMA_FAILS = 0

def gamma(path, **params):
    """API des marchés. Si elle échoue 5 fois de suite, on s'en passe pour ce passage (repli sur les dates des slugs)."""
    global GAMMA_FAILS
    if GAMMA_FAILS >= 5: return None
    q = urllib.parse.urlencode({k: v for k, v in params.items() if v is not None}, doseq=True)
    r = http_json(f"{CFG['GAMMA']}{path}?{q}", retries=2)
    if r is None:
        GAMMA_FAILS += 1
        if GAMMA_FAILS == 5: print("  !! API des marchés indisponible (", LAST_ERR, ") -> repli sur les dates des slugs")
    else: GAMMA_FAILS = 0
    return r

def parse_dt(x):
    if not x: return None
    x = str(x).strip().replace(" ", "T").replace("Z", "+00:00")
    if re.search(r"[+-]\d{2}$", x): x += ":00"
    try:
        d = datetime.fromisoformat(x)
        if d.tzinfo is None: d = d.replace(tzinfo=timezone.utc)
        return d.timestamp()
    except Exception: return None

def paged(path, max_pages=3, **p):
    out, cur = [], None
    for _ in range(max_pages):
        r = get(path, **dict(p, cursor=cur))
        if not r: break
        d = r.get("data") or []
        out += d if isinstance(d, list) else [d]
        pg = r.get("pagination") or {}
        cur = pg.get("next_cursor")
        if not pg.get("has_more") or not cur: break
    return out

def clamp(x, a=0.0, b=1.0): return max(a, min(b, x))
def fnum(x):
    try: return float(x)
    except (TypeError, ValueError): return 0.0

# ---------------------------------------------------------------- normalisation
def norm(t):
    ts = t.get("timestamp") or 0
    if isinstance(ts, str):
        try: ts = datetime.fromisoformat(ts.replace("Z", "+00:00")).timestamp()
        except Exception: ts = 0
    ts = float(ts)
    if ts > 1e11: ts /= 1000
    return dict(
        wallet=(t.get("proxy_wallet") or t.get("wallet") or "").lower(),
        side=(t.get("side") or "").upper(),
        token=str(t.get("token_id") or t.get("asset_id") or t.get("assetId") or ""),
        cond=t.get("condition_id") or t.get("conditionId") or "",
        size=fnum(t.get("size")), price=fnum(t.get("price")), ts=ts,
        title=t.get("title") or "", slug=t.get("slug") or "",
        event_slug=t.get("event_slug") or t.get("eventSlug") or "",
        outcome=t.get("outcome") or "")

def event_key(t):
    m = re.match(r"^(.*?\d{4}-\d{2}-\d{2})", t["slug"])
    if m: return m.group(1)
    return t["event_slug"] or t["cond"]

# ---------------------------------------------------------------- infos marchés (sport ? heure du match ?)
DATE_SLUG = re.compile(r"\d{4}-\d{2}-\d{2}")

def market_info(con, conds, closed_first=False):
    """{condition_id: (sport, game_start)}  sport = 1 vrai match, 0 autre marché, -1 inconnu.
    Un marché est un 'vrai match' s'il a une heure de coup d'envoi (gameStartTime). Résultats mis en cache."""
    conds = [c for c in set(conds) if c]
    out, todo = {}, []
    for i in range(0, len(conds), 500):
        chunk = conds[i:i + 500]
        q = "SELECT cond, sport, game_start, fetched FROM markets WHERE cond IN (%s)" % ",".join("?" * len(chunk))
        for r in con.execute(q, chunk):
            if r["sport"] == -1 and time.time() - r["fetched"] > 6 * 3600: continue   # inconnu : on réessaie plus tard
            out[r["cond"]] = (r["sport"], r["game_start"])
    todo = [c for c in conds if c not in out]
    if len(todo) > 200: print(f"  {len(todo)} marchés à identifier ({len(out)} déjà en cache)")
    passes = (dict(closed="true"), dict()) if closed_first else (dict(), dict(closed="true"))
    for i in range(0, len(todo), 50):
        if i and i % 2000 == 0: print(f"    {i}/{len(todo)} marchés identifiés")
        chunk, found = todo[i:i + 50], {}
        if GAMMA_FAILS >= 5:                       # API marchés HS : on note 'inconnu' sans appeler
            for c in chunk: out[c] = (-1, None)
            continue
        for extra in passes:
            missing = [c for c in chunk if c not in found]
            if not missing: break
            r = gamma("/markets", condition_ids=missing, limit=100, **extra)
            for m in (r if isinstance(r, list) else (r or {}).get("data") or []):
                cid = m.get("conditionId") or m.get("condition_id")
                if cid: found[cid] = parse_dt(m.get("gameStartTime") or m.get("game_start_time"))
        rows = []
        for c in chunk:
            if c in found: v = (1 if found[c] else 0, found[c])
            else: v = (-1, None)
            out[c] = v; rows.append((c, v[0], v[1], time.time()))
        con.executemany("INSERT OR REPLACE INTO markets VALUES(?,?,?,?)", rows); con.commit()
    return out

def is_sport(info, slug=""):
    sp = info[0] if info else -1
    return sp == 1 or (sp == -1 and bool(DATE_SLUG.search(slug or "")))   # repli si l'API marchés ne répond pas

# ---------------------------------------------------------------- notation des wallets
def fetch_history(w):
    """Positions terminées du wallet : vendues (CLOSED), gagnées non encaissées (REDEEMABLE),
    perdues non encaissées (REDEEMABLE_LOST). Sans ce dernier statut, le taux de réussite serait
    gonflé : beaucoup de parieurs ne 'ferment' jamais leurs paris perdus."""
    since = int(time.time() - CFG["HISTORY_DAYS"] * 86400)
    rows = []
    for st in ("CLOSED", "REDEEMABLE", "REDEEMABLE_LOST"):
        base = dict(user=w, status=st, start=since, limit=500)
        r = paged("/positions", max_pages=CFG["HISTORY_PAGES"], sort_by="TIMESTAMP", **base)
        if not r and LAST_ERR.startswith("HTTP 400"):
            r = paged("/positions", max_pages=CFG["HISTORY_PAGES"], **base)
        rows += r
    return rows

def position_pnl(p):
    if p.get("total_pnl") is not None: return fnum(p["total_pnl"])
    return fnum(p.get("realized_pnl")) + fnum(p.get("unrealized_pnl"))

STATS_VERSION = 2   # changer ce numéro force la ré-analyse de tous les wallets

def wallet_stats(rows, minfo=None):
    """Résumé de l'historique SPORT : n paris, réussite, réussite attendue (prix moyen payé), edge, ROI,
    mise habituelle, part des matchs joués des deux côtés, ensemble des paris (pour détecter les jumeaux)."""
    seen, bets, by_cond = set(), [], {}
    for p in rows:
        tok = str(p.get("token_id") or "")
        if not tok or tok in seen: continue
        seen.add(tok)
        cond = p.get("condition_id") or ""
        if minfo is not None and not is_sport(minfo.get(cond), p.get("slug")): continue
        by_cond.setdefault(cond, set()).add(tok)
        price = fnum(p.get("avg_price"))
        # coût = parts achetées sur toute la vie de la position x prix moyen d'achat.
        # (total_cost_usdc peut ne refléter que le reste en portefeuille après des ventes -> ROI absurdes)
        cost = fnum(p.get("total_size")) * price or fnum(p.get("total_cost_usdc"))
        if cost < 1: continue
        bets.append((cost, position_pnl(p), price if 0 < price < 1 else None))
    n = len(bets)
    both = sum(1 for t in by_cond.values() if len(t) > 1) / len(by_cond) if by_cond else 0.0
    tokens = set().union(*by_cond.values()) if by_cond else set()
    if not n:
        return dict(n=0, wins=0, winrate=None, expected=None, edge=None, roi=None, median_stake=None, both=both, tokens=tokens, v=STATS_VERSION)
    wins = sum(1 for _, pl, _ in bets if pl > 0)
    priced = [(pl, pr) for _, pl, pr in bets if pr]
    expected = sum(pr for _, pr in priced) / len(priced) if priced else None
    edge = (sum(1 for pl, _ in priced if pl > 0) / len(priced) - expected) if priced else None
    total_cost = sum(c for c, _, _ in bets)
    return dict(n=n, wins=wins, winrate=wins / n, expected=expected, edge=edge,
                roi=sum(pl for _, pl, _ in bets) / total_cost if total_cost else None,
                median_stake=statistics.median(c for c, _, _ in bets), both=both, tokens=tokens, v=STATS_VERSION)

def is_market_maker(st):
    if st["both"] > CFG["MAX_BOTH_SIDES"]: return True
    return st["n"] >= CFG["MM_MIN_N"] and st["roi"] is not None and abs(st["roi"]) < CFG["MM_MAX_ROI"]

def twin_clusters(token_sets):
    """Regroupe les wallets qui prennent presque toujours les mêmes paris (même personne, ou copy-trading).
    Retourne {wallet: id_de_groupe}."""
    parent = {w: w for w in token_sets}
    def find(x):
        while parent[x] != x: parent[x] = parent[parent[x]]; x = parent[x]
        return x
    ws = list(token_sets)
    for i, a in enumerate(ws):
        A = token_sets[a]
        if len(A) < CFG["TWIN_MIN_SHARED"]: continue
        for b in ws[i + 1:]:
            B = token_sets[b]
            if len(B) < CFG["TWIN_MIN_SHARED"]: continue
            inter = len(A & B)
            if inter >= CFG["TWIN_MIN_SHARED"] and inter / len(A | B) >= CFG["TWIN_JACCARD"]:
                parent[find(a)] = find(b)
    return {w: find(w) for w in ws}

def wallet_score(st, pnl_all, rank_m, top):
    """Score /100. Pondérations : ROI 30, edge vs cotes 25, profit à vie 15, expérience 15, rang du mois 15."""
    k = st["n"] / (st["n"] + CFG["SHRINK"])          # peu de paris => on se méfie
    roi = (st["roi"] or 0) * k
    edge = (st["edge"] or 0) * k
    s = (0.30 * clamp((roi + 0.05) / 0.25)            # -5% -> 0 ; +20% -> max
         + 0.25 * clamp((edge + 0.02) / 0.12)         # -2 pts -> 0 ; +10 pts au-dessus des cotes -> max
         + 0.15 * clamp((math.log10(max(pnl_all, 1)) - 3) / 4)   # 1k$ -> 0 ; 10M$ -> max
         + 0.15 * clamp(st["n"] / 100)                # 100 paris analysés -> max
         + 0.15 * clamp(1 - (rank_m - 1) / max(top, 1)))
    return round(100 * s, 1)

# ---------------------------------------------------------------- logique de pick
def wallet_convictions(trades, cfg=CFG):
    """Pour un wallet : par match, ne garde que sa mise PRINCIPALE (ignore couvertures et petites jambes)."""
    pos = {}
    for t in trades:
        if not t["token"] or t["size"] <= 0: continue
        k = (event_key(t), t["token"])
        p = pos.setdefault(k, dict(buy_usd=0, buy_sh=0, sell_usd=0, t=t))
        usd = t["size"] * t["price"]
        if t["side"] == "BUY": p["buy_usd"] += usd; p["buy_sh"] += t["size"]
        elif t["side"] == "SELL": p["sell_usd"] += usd
        if t["ts"] > p["t"]["ts"]: p["t"] = t
    by_event = {}
    for (ek, tok), p in pos.items():
        net = p["buy_usd"] - p["sell_usd"]
        if net <= 0 or p["buy_sh"] <= 0: continue
        by_event.setdefault(ek, []).append(dict(ek=ek, token=tok, stake=net, avg=p["buy_usd"] / p["buy_sh"], t=p["t"]))
    out = []
    for ek, lst in by_event.items():
        total = sum(x["stake"] for x in lst)
        main = max(lst, key=lambda x: x["stake"])
        if main["stake"] >= cfg["MIN_MAIN_STAKE"] and main["stake"] / total >= cfg["MIN_SHARE"]:
            main["share"] = main["stake"] / total
            out.append(main)
    return out

def build_candidates(all_convictions, cfg=CFG, clusters=None):
    """all_convictions : {wallet: [conviction,...]} -> picks candidats (même match, même côté).
    Les wallets jumeaux (même groupe) ne comptent que pour UN avis."""
    clusters = clusters or {}
    groups = {}
    for w, lst in all_convictions.items():
        for c in lst:
            groups.setdefault((c["ek"], c["token"]), []).append((w, c))
    cands = []
    for (ek, tok), members in groups.items():
        stake = sum(c["stake"] for _, c in members)
        n = len({clusters.get(w, w) for w, _ in members})
        if n < cfg["MIN_WALLETS"] and stake < cfg["SOLO_STAKE"]: continue
        rival_stake = sum(c["stake"] for (e, t), g in groups.items() if e == ek and t != tok for _, c in g)
        if rival_stake >= stake * 0.7: continue   # désaccord entre wallets -> pas de pick
        avg = sum(c["avg"] * c["stake"] for _, c in members) / stake
        t = members[0][1]["t"]
        cands.append(dict(id=f"{ek}|{tok}", ek=ek, token=tok, cond=t["cond"], title=t["title"], outcome=t["outcome"],
                          avg_price=avg, n_wallets=n, stake=stake, members=members, rival_ratio=rival_stake / stake))
    return sorted(cands, key=lambda x: (-x["n_wallets"], -x["stake"]))

def pick_confidence(cand, wstats, drift=0.0):
    """Confiance /100. Chaque wallet apporte une 'force' = score du wallet x taille de sa mise vs SA mise habituelle.
    Les forces se cumulent (plusieurs wallets d'accord => confiance plus haute), puis on retire
    pour le désaccord des autres wallets suivis et pour le prix qui a déjà monté."""
    prod, details, best = 1.0, [], {}
    for w, c in cand["members"]:
        st = wstats.get(w) or {}
        score = st.get("score") or 0
        med = st.get("median_stake") or 0
        ratio = c["stake"] / med if med > 0 else 1.0
        size_f = clamp(0.5 + 0.15 * math.log2(max(ratio, 1e-6)), 0.1, 1.0)   # x1 -> 0.5 ; x4 -> 0.8 ; x10 -> 1
        strength = (score / 100) * size_f
        cl = st.get("cluster") or w
        best[cl] = max(best.get(cl, 0), strength)          # jumeaux : on ne garde que le plus fort
        details.append(dict(w=w, name=st.get("name") or "", score=score, stake=round(c["stake"]),
                            ratio=round(ratio, 2), share=round(c.get("share", 1), 2),
                            winrate=st.get("winrate"), n=st.get("n") or 0, twin=any((wstats.get(o) or {}).get("cluster") == cl for o, _ in cand["members"] if o != w)))
    for v in best.values(): prod *= 1 - 0.7 * v
    conf = 1 - prod
    conf *= 1 - 0.5 * clamp(cand["rival_ratio"] / 0.7)
    conf *= 1 - 0.3 * clamp(max(drift, 0) / CFG["MAX_DRIFT"])
    details.sort(key=lambda d: -d["score"])
    return round(100 * conf, 1), details

def confidence_label(c):
    return "Forte" if c >= 70 else "Bonne" if c >= 55 else "Moyenne" if c >= 40 else "Faible"

def current_price(c):
    rows = [norm(x) for x in (get("/trades", condition=c["cond"], limit=50, taker_only="false") or {}).get("data") or []]
    rows.sort(key=lambda r: -r["ts"])
    for r in rows:
        if r["token"] == c["token"] and r["price"] > 0: return r["price"]
    return None


# ---------------------------------------------------------------- apprentissage (amélioration continue)
# Point de départ : la probabilité du MARCHÉ (le prix). Le modèle apprend, sur les picks réglés, de combien chaque
# signal doit faire monter ou descendre cette probabilité. Avec peu de données, la prudence (MODEL_PRIOR) le garde
# collé au marché ; il n'est activé que s'il prédit MIEUX que le marché sur des picks qu'il n'a pas vus (validation croisée).
FEATS = [("conf", "Confiance de base (formule)"), ("n_indep", "Nombre d'avis indépendants"),
         ("best_score", "Score du meilleur wallet"), ("avg_score", "Score moyen des wallets"),
         ("size", "Mise vs habitude"), ("rival", "Désaccord d'autres wallets"),
         ("early", "Pari pris longtemps avant le match"), ("price", "Prix (favori vs outsider)")]
MODEL = {}

def pick_features(conf, details, n_indep, rival_ratio, entry, game_start, created):
    scores = [d.get("score") or 0 for d in details] or [0]
    ratios = [d.get("ratio") or 1 for d in details] or [1]
    hrs = (game_start - created) / 3600 if game_start and created else 12
    return dict(conf=conf / 100, n_indep=math.log(max(n_indep or 1, 1)), best_score=max(scores) / 100,
                avg_score=sum(scores) / len(scores) / 100, size=clamp(math.log2(max(max(ratios), 1e-3)), -3, 7),
                rival=rival_ratio or 0, early=math.log1p(clamp(hrs, 0, 72)), price=entry)

def features_of(p):
    """Features d'un pick ; reconstruites depuis les détails pour les picks enregistrés avant l'apprentissage."""
    if p.get("features"):
        f = p["features"] if isinstance(p["features"], dict) else json.loads(p["features"])
        if all(k in f for k, _ in FEATS): return f
    det = p["details"] if isinstance(p["details"], list) else json.loads(p["details"] or "[]")
    return pick_features(p.get("confidence") or 0, det, p.get("n_wallets") or 1, 0, p["entry"], p.get("game_start"), p.get("created"))

def logit(p): p = clamp(p, 0.01, 0.99); return math.log(p / (1 - p))
def sigmoid(z): return 1 / (1 + math.exp(-clamp(z, -30, 30)))

def _fit(X, off, y, prior):
    n, k = len(X), len(X[0])
    mu = [sum(x[j] for x in X) / n for j in range(k)]
    sd = [max((sum((x[j] - mu[j]) ** 2 for x in X) / n) ** 0.5, 1e-6) for j in range(k)]
    Z = [[(x[j] - mu[j]) / sd[j] for j in range(k)] for x in X]
    w, b, lr = [0.0] * k, 0.0, 0.3
    for _ in range(400):
        gw, gb = [0.0] * k, 0.0
        for z, o, t in zip(Z, off, y):
            e = sigmoid(o + b + sum(wj * zj for wj, zj in zip(w, z))) - t
            gb += e
            for j in range(k): gw[j] += e * z[j]
        b -= lr * (gb + prior * b) / n
        w = [wj - lr * (g + prior * wj) / n for wj, g in zip(w, gw)]
    return dict(w=w, b=b, mu=mu, sd=sd)

def _pred(m, x, entry):
    return sigmoid(logit(entry) + m["b"] + sum(wj * (xj - mj) / sj for wj, xj, mj, sj in zip(m["w"], x, m["mu"], m["sd"])))

def model_predict(model, feats, entry):
    return _pred(model, [feats[k] for k, _ in FEATS], entry)

def _logloss(p, y): p = clamp(p, 1e-4, 1 - 1e-4); return -(y * math.log(p) + (1 - y) * math.log(1 - p))

def train_model(done):
    rows = [r for r in done if r.get("entry") and r.get("final") is not None]
    out = dict(n=len(rows), active=False, need=CFG["MODEL_MIN"])
    # test "en conditions réelles" : picks où le modèle avait donné une proba AVANT le match
    fw = [r for r in rows if r.get("p_model")]
    if fw:
        y = [min(max(r["final"], 0), 1) for r in fw]
        out["forward"] = dict(n=len(fw), model=sum(_logloss(r["p_model"], t) for r, t in zip(fw, y)) / len(fw),
                              market=sum(_logloss(r["entry"], t) for r, t in zip(fw, y)) / len(fw),
                              pred=sum(r["p_model"] for r in fw), real=sum(y))
    if len(rows) < 20: return out
    rows.sort(key=lambda r: r.get("created") or 0)
    X = [[features_of(r)[k] for k, _ in FEATS] for r in rows]
    off = [logit(r["entry"]) for r in rows]
    y = [min(max(r["final"], 0), 1) for r in rows]
    # validation croisée en 5 blocs : chaque pick est prédit par un modèle qui ne l'a pas vu
    cv_m = cv_k = 0.0
    for f in range(5):
        tr = [i for i in range(len(rows)) if i % 5 != f]; te = [i for i in range(len(rows)) if i % 5 == f]
        m = _fit([X[i] for i in tr], [off[i] for i in tr], [y[i] for i in tr], CFG["MODEL_PRIOR"])
        for i in te:
            cv_m += _logloss(_pred(m, X[i], rows[i]["entry"]), y[i]); cv_k += _logloss(rows[i]["entry"], y[i])
    cv_m /= len(rows); cv_k /= len(rows)
    m = _fit(X, off, y, CFG["MODEL_PRIOR"])
    preds = [_pred(m, x, r["entry"]) for x, r in zip(X, rows)]
    calib = []
    for lo, hi in ((0, .35), (.35, .5), (.5, .65), (.65, 1.01)):
        idx = [i for i, p in enumerate(preds) if lo <= p < hi]
        if idx: calib.append(dict(range=f"{lo*100:.0f}-{min(hi,1)*100:.0f} %", n=len(idx),
                                  pred=sum(preds[i] for i in idx) / len(idx), real=sum(y[i] for i in idx) / len(idx),
                                  market=sum(rows[i]["entry"] for i in idx) / len(idx)))
    out.update(m, cv_model=cv_m, cv_market=cv_k, gain=(cv_k - cv_m) / cv_k * 100, calib=calib, intercept=m["b"],
               coefs=sorted([dict(name=lab, w=w) for (k, lab), w in zip(FEATS, m["w"])], key=lambda c: -abs(c["w"])),
               active=len(rows) >= CFG["MODEL_MIN"] and cv_m < cv_k)
    return out


# ---------------------------------------------------------------- mon suivi (mes vrais paris)
def _mycon():
    con = sqlite3.connect(CFG["DB"], timeout=15); con.row_factory = sqlite3.Row
    return con

def mybets_action(path, d):
    con = _mycon()
    try:
        if path == "/api/mybets":
            pid = str(d.get("pick_id") or "")
            odds, stake = float(d.get("odds") or 0), float(d.get("stake") or 0)
            if not con.execute("SELECT 1 FROM picks WHERE id=?", (pid,)).fetchone(): raise ValueError("pick inconnu")
            if not 1.01 <= odds <= 100: raise ValueError("cote invalide (entre 1,01 et 100)")
            if not 0 < stake <= 1e7: raise ValueError("mise invalide")
            con.execute("INSERT INTO mybets(pick_id, created, odds, stake) VALUES(?,?,?,?)", (pid, time.time(), odds, stake))
        elif path == "/api/mybets/result":
            res = str(d.get("result") or "")
            if res not in ("auto", "won", "lost", "void"): raise ValueError("résultat invalide")
            con.execute("UPDATE mybets SET result=? WHERE id=?", (res, int(d.get("id") or 0)))
        elif path == "/api/mybets/delete":
            con.execute("DELETE FROM mybets WHERE id=?", (int(d.get("id") or 0),))
        elif path == "/api/settings":
            bk = float(d.get("bankroll") or 0)
            if not 0 < bk <= 1e8: raise ValueError("capital invalide")
            con.execute("INSERT OR REPLACE INTO settings VALUES('bankroll', ?)", (str(bk),))
        else: raise ValueError("action inconnue")
        con.commit()
    finally: con.close()

def mybets_report():
    """Mes paris + statut calculé : réglé automatiquement quand le pick est réglé (ou résultat forcé à la main)."""
    con = _mycon()
    try:
        st = {r["k"]: r["v"] for r in con.execute("SELECT k, v FROM settings")}
        rows = [dict(r) for r in con.execute("""SELECT b.*, p.title, p.outcome, p.entry, p.status AS pstatus, p.final,
                p.game_start, p.confidence FROM mybets b LEFT JOIN picks p ON p.id = b.pick_id ORDER BY b.created DESC""")]
    finally: con.close()
    for r in rows:
        f = {"won": 1.0, "lost": 0.0}.get(r["result"])
        if r["result"] == "void": r["state"], r["profit"] = "void", 0.0
        elif f is None and r["pstatus"] == "done" and r["final"] is not None: f = r["final"]
        if r["result"] != "void":
            if f is None: r["state"], r["profit"] = "pending", None
            else:
                r["profit"] = r["stake"] * r["odds"] * f - r["stake"]
                r["state"] = "won" if f >= 0.99 else "lost" if f <= 0.01 else "partial"
        r["pick_odds"] = 1 / r["entry"] if r.get("entry") else None
    done = [r for r in rows if r["state"] in ("won", "lost", "partial")]
    staked = sum(r["stake"] for r in done); profit = sum(r["profit"] for r in done)
    curve, acc = [], 0.0
    for r in sorted(done, key=lambda r: r["created"]): acc += r["profit"]; curve.append(round(acc, 2))
    bankroll = float(st["bankroll"]) if st.get("bankroll") else None
    peak, low, bal = bankroll or 0, 0.0, bankroll or 0
    for c in curve:
        v = (bankroll or 0) + c; peak = max(peak, v); low = min(low, v - peak)
    return dict(bets=rows, curve=curve, bankroll=bankroll, balance=(bankroll + profit) if bankroll else None,
                max_drawdown=low, model_active=bool(MODEL.get("active")), stats=dict(
        n=len(rows), pending=sum(1 for r in rows if r["state"] == "pending"),
        open_stake=sum(r["stake"] for r in rows if r["state"] == "pending"), settled=len(done),
        wins=sum(1 for r in done if r["state"] == "won"), losses=sum(1 for r in done if r["state"] == "lost"),
        staked=staked, profit=profit, roi=(profit / staked * 100) if staked else 0,
        avg_odds=(sum(r["odds"] for r in done) / len(done)) if done else None))

# ---------------------------------------------------------------- base de données
def ensure_cols(con, table, cols):
    have = {r[1] for r in con.execute(f"PRAGMA table_info({table})")}
    for c, t in cols.items():
        if c not in have: con.execute(f"ALTER TABLE {table} ADD COLUMN {c} {t}")

def db():
    con = sqlite3.connect(CFG["DB"], check_same_thread=False); con.row_factory = sqlite3.Row
    con.execute("""CREATE TABLE IF NOT EXISTS picks(id TEXT PRIMARY KEY, created REAL, title TEXT, outcome TEXT,
        token TEXT, cond TEXT, entry REAL, n_wallets INT, stake REAL, confidence REAL, details TEXT,
        status TEXT DEFAULT 'open', final REAL, profit REAL, settled REAL)""")
    con.execute("""CREATE TABLE IF NOT EXISTS wallets(addr TEXT PRIMARY KEY, name TEXT, pnl_all REAL, pnl_month REAL,
        rank_m INT, n INT, winrate REAL, expected REAL, edge REAL, roi REAL, median_stake REAL, score REAL, updated REAL)""")
    con.execute("CREATE TABLE IF NOT EXISTS markets(cond TEXT PRIMARY KEY, sport INT, game_start REAL, fetched REAL)")
    con.execute("CREATE TABLE IF NOT EXISTS board(addr TEXT PRIMARY KEY, name TEXT, pnl_all REAL, pnl_month REAL, rank INT, fetched REAL)")
    con.execute("CREATE TABLE IF NOT EXISTS wstat(addr TEXT PRIMARY KEY, stats TEXT, tokens TEXT, analyzed REAL)")
    con.execute("CREATE TABLE IF NOT EXISTS conv(addr TEXT PRIMARY KEY, data TEXT, ts REAL)")
    con.execute("""CREATE TABLE IF NOT EXISTS mybets(id INTEGER PRIMARY KEY AUTOINCREMENT, pick_id TEXT, created REAL,
        odds REAL, stake REAL, result TEXT DEFAULT 'auto')""")
    con.execute("CREATE TABLE IF NOT EXISTS settings(k TEXT PRIMARY KEY, v TEXT)")
    ensure_cols(con, "picks", dict(game_start="REAL", close="REAL", close_ts="REAL", features="TEXT", p_model="REAL", ev="REAL"))
    ensure_cols(con, "wallets", dict(both="REAL DEFAULT 0", mm="INT DEFAULT 0", cluster="TEXT", twins="INT DEFAULT 0"))
    con.commit()
    restore_history(con)
    return con

PICK_COLS = ["id", "created", "title", "outcome", "token", "cond", "entry", "n_wallets", "stake", "confidence", "details",
             "status", "final", "profit", "settled", "game_start", "close", "close_ts", "features", "p_model", "ev"]

def restore_history(con):
    """Filet de sécurité : si la base est vide mais qu'un historique history.json existe (ex. sur GitHub),
    on recharge tous les picks depuis ce fichier."""
    path = os.path.join(CFG["WEB"], "history.json")
    if con.execute("SELECT COUNT(*) FROM picks").fetchone()[0] or not os.path.exists(path): return
    try:
        rows = json.load(open(path, encoding="utf-8"))
        con.executemany(f"INSERT OR IGNORE INTO picks({','.join(PICK_COLS)}) VALUES({','.join('?' * len(PICK_COLS))})",
                        [[json.dumps(r[c]) if c == "details" and not isinstance(r.get(c), str) else r.get(c) for c in PICK_COLS]
                         for r in rows])
        con.commit(); print(f"{len(rows)} picks rechargés depuis history.json")
    except Exception as e: print("history.json illisible :", e)

def notify(text):
    print(text)
    if CFG["WEBHOOK"]:
        try:
            req = urllib.request.Request(CFG["WEBHOOK"], data=json.dumps({"content": text}).encode(),
                                         headers={"Content-Type": "application/json", "User-Agent": "pickscan/2.0"})
            urllib.request.urlopen(req, timeout=15)
        except Exception as e: print("webhook:", e)

# ---------------------------------------------------------------- étapes
def refresh_wallets(con, deadline=None):
    """Sélection + notation des wallets, INCRÉMENTALE : chaque wallet analysé est sauvegardé tout de suite.
    Si le temps manque (GitHub), le passage suivant reprend là où on s'est arrêté."""
    lim, now = CFG["TOP_WALLETS"], time.time()
    board_ts = con.execute("SELECT MAX(fetched) FROM board").fetchone()[0] or 0
    if now - board_ts > CFG["WALLET_REFRESH"]:
        t0 = time.time()
        m = (get("/leaderboard", time_period="month", category=CFG["CATEGORY"], sort_by="PNL", limit=lim) or {}).get("data")
        a = (get("/leaderboard", time_period="all", category=CFG["CATEGORY"], sort_by="PNL", limit=min(lim * 4, 1000)) or {}).get("data")
        if not m or not a:
            print("!! Classement indisponible. Dernière erreur :", LAST_ERR)
            print("   (vérifie ta connexion / DNS / VPN / pare-feu, puis relance)")
        else:
            allp = {r["user_id"].lower(): r for r in a}
            keep = [r for r in m if r["user_id"].lower() in allp and fnum(r["pnl"]) > 0 and fnum(allp[r["user_id"].lower()]["pnl"]) > 0]
            con.execute("DELETE FROM board")
            con.executemany("INSERT INTO board VALUES(?,?,?,?,?,?)",
                            [(r["user_id"].lower(), r.get("user_name") or "", fnum(allp[r["user_id"].lower()]["pnl"]), fnum(r["pnl"]),
                              int(fnum(r.get("rank")) or i), now) for i, r in enumerate(keep, 1)]); con.commit()
            board_ts = now
            print(f"Classement récupéré en {time.time() - t0:.1f} s : {len(keep)} wallets rentables (mois ET à vie).")
    board = [dict(r) for r in con.execute("SELECT * FROM board ORDER BY rank")]
    done = {r["addr"]: (r["analyzed"] if json.loads(r["stats"]).get("v") == STATS_VERSION else 0)
            for r in con.execute("SELECT addr, analyzed, stats FROM wstat")}
    todo = [b["addr"] for b in board if (done.get(b["addr"]) or 0) < board_ts - 60]
    if todo:
        print(f"Analyse de l'historique sport ({CFG['HISTORY_DAYS']} j) : {len(board) - len(todo)}/{len(board)} wallets déjà à jour, "
              f"{len(todo)} à faire" + (" (on continue au prochain passage si le temps manque)" if deadline else ""))
    n_done = 0
    for w in todo:
        if deadline and time.time() > deadline: break
        rows = fetch_history(w)
        if deadline and time.time() > deadline: break          # historique peut-être incomplet : on refera ce wallet
        minfo = market_info(con, [p.get("condition_id") for p in rows], closed_first=True)
        st = wallet_stats(rows, minfo)
        tokens = sorted(st.pop("tokens"))
        con.execute("INSERT OR REPLACE INTO wstat VALUES(?,?,?,?)", (w, json.dumps(st), json.dumps(tokens), time.time()))
        con.commit(); n_done += 1
        if n_done % 10 == 0: print(f"  {len(board) - len(todo) + n_done}/{len(board)} wallets analysés")
    # reconstruction de la table des wallets à partir de tout ce qui est déjà analysé
    cache = {r["addr"]: r for r in con.execute("SELECT * FROM wstat")}
    stats = {}
    for b in board:
        c = cache.get(b["addr"])
        if not c: continue
        st = json.loads(c["stats"]); st["tokens"] = set(json.loads(c["tokens"]))
        st.update(name=b["name"], pnl_all=b["pnl_all"], pnl_month=b["pnl_month"], rank=b["rank"], mm=is_market_maker(st),
                  analyzed=c["analyzed"])
        st["score"] = wallet_score(st, st["pnl_all"], st["rank"], lim)
        stats[b["addr"]] = st
    clusters = twin_clusters({w: st["tokens"] for w, st in stats.items() if not st["mm"]})
    sizes = {}
    for c in clusters.values(): sizes[c] = sizes.get(c, 0) + 1
    rows = [(w, st["name"], st["pnl_all"], st["pnl_month"], st["rank"], st["n"], st["winrate"], st["expected"], st["edge"],
             st["roi"], st["median_stake"], st["score"], st["analyzed"], st["both"], int(st["mm"]), clusters.get(w, w),
             sizes.get(clusters.get(w, w), 1) - 1) for w, st in stats.items()]
    con.execute("DELETE FROM wallets")
    con.executemany("""INSERT INTO wallets(addr,name,pnl_all,pnl_month,rank_m,n,winrate,expected,edge,roi,median_stake,score,
                       updated,both,mm,cluster,twins) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""", rows); con.commit()
    if todo or n_done:
        n_mm = sum(1 for x in rows if x[14]); n_tw = sum(1 for x in rows if x[16])
        followed = sum(1 for x in rows if x[11] >= CFG["MIN_WALLET_SCORE"] and not x[14])
        print(f"{followed} wallets suivis (score >= {CFG['MIN_WALLET_SCORE']}) sur {len(rows)}/{len(board)} notés. "
              f"{n_mm} teneur(s) de marché exclu(s), {n_tw} wallet(s) dans un groupe de jumeaux.")
    return len(todo) == n_done

def scan(con):
    since = int(time.time() - CFG["LOOKBACK_H"] * 3600)
    wstats = {r["addr"]: dict(r) for r in con.execute("SELECT * FROM wallets WHERE score >= ? AND mm = 0", (CFG["MIN_WALLET_SCORE"],))}
    print(f"Scan de {len(wstats)} wallets (paris des {CFG['LOOKBACK_H']} dernières heures)...")
    # les wallets scannés il y a le plus longtemps passent en premier ; leurs mises sont gardées en mémoire 2 h,
    # donc même un scan partiel (GitHub freiné) combine les avis de tous les wallets.
    last = {r["addr"]: r["ts"] for r in con.execute("SELECT addr, ts FROM conv")}
    n_scanned = 0
    for w in sorted(wstats, key=lambda x: last.get(x, 0)):
        if DEADLINE and time.time() > DEADLINE:
            print(f"  (temps écoulé : {n_scanned}/{len(wstats)} wallets scannés, les autres au prochain passage)"); break
        raw = paged("/trades", user=w, start=since, limit=1000, taker_only="false")
        if DEADLINE and time.time() > DEADLINE: break
        rows = [norm(x) for x in raw]
        c = wallet_convictions([r for r in rows if r["ts"] >= since])
        con.execute("INSERT OR REPLACE INTO conv VALUES(?,?,?)", (w, json.dumps(c), time.time())); n_scanned += 1
    con.commit()
    convs = {}
    for r in con.execute("SELECT addr, data FROM conv WHERE ts > ?", (time.time() - 2 * 3600,)):
        if r["addr"] in wstats:
            c = [x for x in json.loads(r["data"]) if x["t"]["ts"] >= since]
            if c: convs[r["addr"]] = c
    cands = build_candidates(convs, clusters={w: s["cluster"] or w for w, s in wstats.items()})
    print(f"  {len(convs)} wallets avec une mise de conviction, {len(cands)} pick(s) candidat(s) avant filtres.")
    minfo = market_info(con, [c["cond"] for c in cands])
    new = 0
    for c in cands:
        if con.execute("SELECT 1 FROM picks WHERE id=?", (c["id"],)).fetchone(): continue
        info = minfo.get(c["cond"])
        if info and info[0] == 0: continue                                   # pas un vrai match
        game_start = info[1] if info else None
        if game_start and time.time() >= game_start - 60: continue           # match déjà commencé : cotes live
        cur = current_price(c)
        entry = cur or c["avg_price"]
        drift = (cur / c["avg_price"] - 1) if cur and c["avg_price"] else 0.0
        if drift > CFG["MAX_DRIFT"]: continue                                  # la value est déjà partie
        if not (CFG["PRICE_MIN"] <= entry <= CFG["PRICE_MAX"]): continue
        conf, details = pick_confidence(c, wstats, drift)
        if conf < CFG["MIN_CONFIDENCE"]: continue
        now = time.time()
        feats = pick_features(conf, details, c["n_wallets"], c["rival_ratio"], entry, game_start, now)
        p_model = model_predict(MODEL, feats, entry) if MODEL.get("active") else None
        ev = (p_model / entry - 1) if p_model else None
        con.execute("""INSERT INTO picks(id,created,title,outcome,token,cond,entry,n_wallets,stake,confidence,details,
                       game_start,close,close_ts,features,p_model,ev) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (c["id"], now, c["title"], c["outcome"], c["token"], c["cond"], entry, c["n_wallets"],
                     c["stake"], conf, json.dumps(details), game_start, entry, now, json.dumps(feats), p_model, ev))
        con.commit(); new += 1
        kick = datetime.fromtimestamp(game_start, LOCAL_TZ).strftime(" | match %d/%m %H:%M") if game_start else ""
        msg = (f"PICK [{confidence_label(conf)} {conf:.0f}%]  {c['title']} -> {c['outcome']} | cote ~{1/entry:.2f} "
               f"| {c['n_wallets']} avis indépendant(s) | ${c['stake']:,.0f} misés{kick}")
        if ev is not None: msg += f" | proba estimée {p_model*100:.0f}% (marché {entry*100:.0f}%), value {ev*100:+.1f}%"
        alert = (ev >= CFG["ALERT_EV"]) if ev is not None else (conf >= CFG["ALERT_CONFIDENCE"])
        if alert: notify(msg)
        else: print(msg)
    return new

def track_closing(con):
    """Relève la cote des picks ouverts jusqu'au coup d'envoi : la dernière valeur = cote de clôture (CLV)."""
    now = time.time()
    for p in con.execute("SELECT * FROM picks WHERE status='open' AND game_start IS NOT NULL AND game_start > ?", (now,)).fetchall():
        cur = current_price(p)
        if cur: con.execute("UPDATE picks SET close=?, close_ts=? WHERE id=?", (cur, now, p["id"]))
    con.commit()

def clv(p):
    """+ = on a eu une meilleure cote que la clôture (bon signe). None si pas mesurable."""
    gs, cl, ts = p.get("game_start"), p.get("close"), p.get("close_ts")
    if not gs or not cl or not ts or time.time() < gs or gs - ts > CFG["CLV_MAX_GAP"] or not p.get("entry"): return None
    return cl / p["entry"] - 1

def token_final_price(p):
    """Prix final du token (1 = gagné, 0 = perdu) ou None si pas encore résolu."""
    for params in (dict(token_id=p["token"]), dict(condition=p["cond"])):
        d = (get("/tokens", **params) or {}).get("data")
        rows = d if isinstance(d, list) else [d] if d else []
        for x in rows:
            tid = str(x.get("token_id") or x.get("id") or "")
            if tid == p["token"] or ("token_id" in params and len(rows) == 1):
                if x.get("resolved") and x.get("final_price") is not None: return float(x["final_price"])
                return None
    return None

def settle(con, deadline=None):
    for p in con.execute("SELECT * FROM picks WHERE status='open' AND created < ?", (time.time() - 1800,)).fetchall():
        if deadline and time.time() > deadline: break
        fin = token_final_price(p)
        if fin is None: continue
        profit = CFG["PAPER_STAKE"] * (fin / p["entry"] - 1)
        con.execute("UPDATE picks SET status='done', final=?, profit=?, settled=? WHERE id=?", (fin, profit, time.time(), p["id"]))
    con.commit()

BUCKETS = [("Forte (70%+)", 70, 101), ("Bonne (55-70%)", 55, 70), ("Moyenne (40-55%)", 40, 55), ("Faible (<40%)", -1, 40)]

def export(con):
    os.makedirs(CFG["WEB"], exist_ok=True)
    rows = []
    for r in con.execute("SELECT * FROM picks ORDER BY created DESC"):
        d = dict(r); d["details"] = json.loads(d["details"] or "[]"); d["label"] = confidence_label(d["confidence"] or 0)
        d["clv"] = clv(d)
        rows.append(d)
    started = [r for r in rows if r["clv"] is not None]   # CLV mesurable dès le coup d'envoi, sans attendre le résultat
    global MODEL
    MODEL = train_model([r for r in rows if r["status"] == "done"])
    for r in rows:
        if r["status"] == "open" and MODEL.get("active"):
            r["p_live"] = model_predict(MODEL, features_of(r), r["entry"]); r["ev_live"] = r["p_live"] / r["entry"] - 1
    track = {}
    for r in rows:
        if r["status"] != "done": continue
        for d in r["details"]:
            t = track.setdefault(d["w"], [0, 0.0, 0.0]); t[0] += 1; t[1] += min(max(r["final"], 0), 1); t[2] += r["entry"]
    done = [r for r in rows if r["status"] == "done"]
    def summary(lst):
        st = CFG["PAPER_STAKE"] * len(lst); pr = sum(r["profit"] for r in lst)
        return dict(n=len(lst), wins=sum(1 for r in lst if r["final"] >= 0.99), staked=st, profit=pr,
                    roi=(pr / st * 100) if st else 0,
                    avg_odds=(sum(1 / r["entry"] for r in lst) / len(lst)) if lst else 0)
    def clv_sum(lst):
        v = [r["clv"] for r in lst if r["clv"] is not None]
        return dict(clv_n=len(v), clv_avg=(sum(v) / len(v)) if v else None,
                    clv_beat=(sum(1 for x in v if x > 0) / len(v)) if v else None)
    inb = lambda r, lo, hi: lo <= (r["confidence"] or 0) < hi
    buckets = [dict(name=n, **summary([r for r in done if inb(r, lo, hi)]), **clv_sum([r for r in started if inb(r, lo, hi)]))
               for n, lo, hi in BUCKETS]
    data = dict(updated=datetime.now(timezone.utc).isoformat(timespec="seconds"), stake=CFG["PAPER_STAKE"],
                min_score=CFG["MIN_WALLET_SCORE"], total=dict(**summary(done), **clv_sum(started)), buckets=buckets,
                open=[r for r in rows if r["status"] == "open"], done=done[:200],
                model={k: v for k, v in MODEL.items() if k in ("n", "active", "need", "cv_model", "cv_market", "gain",
                                                               "coefs", "calib", "intercept", "forward")},
                wallets=[dict(r, track=track.get(r["addr"])) for r in con.execute("SELECT * FROM wallets ORDER BY score DESC LIMIT 150")])
    with open(os.path.join(CFG["WEB"], "history.json"), "w", encoding="utf-8") as f:
        json.dump([{c: r.get(c) for c in PICK_COLS} for r in rows], f, indent=0)
    tmp = os.path.join(CFG["WEB"], "data.json.tmp")
    with open(tmp, "w", encoding="utf-8") as f: json.dump(data, f)
    os.replace(tmp, os.path.join(CFG["WEB"], "data.json"))
    with open(os.path.join(CFG["WEB"], "index.html"), "w", encoding="utf-8") as f: f.write(HTML)

HTML = """<!doctype html><html lang=fr><meta charset=utf-8><meta name=viewport content="width=device-width,initial-scale=1">
<title>PickScan FR</title><style>
:root{--bg:#fff;--fg:#1a1a1a;--mut:#666;--line:#e3e3e3;--ok:#0a7d3b;--ko:#b3261e;--mid:#a86b00;--chip:#f2f2f2}
@media(prefers-color-scheme:dark){:root{--bg:#141414;--fg:#eee;--mut:#999;--line:#333;--ok:#4cd07d;--ko:#ff7b72;--mid:#e0a84a;--chip:#222}}
body{font:15px system-ui,sans-serif;background:var(--bg);color:var(--fg);padding:16px;max-width:1150px;margin:auto}
h1{font-size:22px;margin:.2em 0}h2{font-size:17px;margin:1.6em 0 .4em}.mut{color:var(--mut);font-size:13px}
.kpis{display:flex;gap:12px;flex-wrap:wrap;margin-top:10px}.k{border:1px solid var(--line);border-radius:10px;padding:10px 14px;min-width:120px}
.k b{display:block;font-size:20px}table{width:100%;border-collapse:collapse}th,td{text-align:left;padding:6px 8px;border-bottom:1px solid var(--line);vertical-align:top}
th{font-size:13px;color:var(--mut);font-weight:600}.wrap{overflow-x:auto}.ok{color:var(--ok)}.ko{color:var(--ko)}.mid{color:var(--mid)}
.conf{font-weight:700;font-size:16px}.chip{display:inline-block;background:var(--chip);border-radius:6px;padding:1px 6px;margin:1px 0;font-size:12px}
.bar{height:6px;border-radius:3px;background:var(--line);width:80px}.bar i{display:block;height:6px;border-radius:3px}
details summary{cursor:pointer;color:var(--mut);font-size:13px}
button,select,input{font:inherit;color:var(--fg);background:var(--chip);border:1px solid var(--line);border-radius:8px;padding:5px 10px}
button{cursor:pointer}button.pri{background:var(--ok);color:#fff;border-color:var(--ok)}
#modal{display:none;position:fixed;inset:0;background:#0009;align-items:center;justify-content:center;z-index:9}
#modal>div{background:var(--bg);padding:18px;border-radius:12px;max-width:380px;width:92%}
#modal label{display:block;margin:10px 0 4px;font-size:13px;color:var(--mut)}#modal input{width:100%;box-sizing:border-box}
.warn{border:1px solid var(--ko);color:var(--ko);border-radius:10px;padding:10px 14px;margin:10px 0}
.note{border:1px solid var(--line);border-radius:10px;padding:10px 14px;margin:10px 0;font-size:13px}</style>
<h1>PickScan FR</h1><div class=mut id=up></div>
<div class=mut>Paris fictifs (paper). Pas un conseil financier. 18+.</div>
<details><summary>Comment lire la confiance ?</summary><div class=mut style="margin:.5em 0">
La <b>confiance</b> est un score (0-100 %) qui combine : le <b>score des wallets</b> qui ont misé (réussite vs cotes, ROI, expérience, profit),
la <b>taille de leur mise par rapport à leur mise habituelle</b> (×3 = mise 3 fois plus grosse que d'habitude), le <b>nombre de wallets d'accord</b>,
un éventuel <b>désaccord</b> d'autres wallets suivis et le <b>prix qui a déjà monté</b>.<br>
Les <b>wallets jumeaux</b> (même personne ou copy-trading) ne comptent que pour un avis ; les <b>teneurs de marché</b> sont exclus.<br>
Le <b>CLV</b> compare notre cote à la cote juste avant le coup d'envoi : +5 % = on a pris le pari à un meilleur prix que la clôture.
Si la plupart des picks ont un CLV positif, le signal est bon, même avant d'avoir beaucoup de résultats. C'est l'indicateur le plus fiable à court terme.<br>
L'<b>apprentissage</b> part de la probabilité du marché et apprend, sur les picks réglés, quels signaux la battent vraiment.
Il ne s'active que s'il prédit mieux que le marché sur des picks qu'il n'a pas vus. Une fois actif, la colonne <b>Proba estimée</b>
donne sa probabilité de gain, et la <b>value</b> = proba estimée × cote − 1 (positif = pari intéressant).<br>
La confiance de base n'est <b>pas</b> une probabilité de gagner : la probabilité implicite du marché, c'est 1 / cote. Le tableau "Est-ce que la confiance marche ?"
montre, une fois assez de picks réglés, si les tranches hautes gagnent vraiment plus. Attends au moins 30-50 picks par tranche avant de conclure.</div></details>
<div class=kpis id=k></div>
<h2>Mon suivi</h2><div id=mys></div><div class=kpis id=myk></div><div id=mychart></div><div class=wrap><table id=myt></table></div>
<h2>Picks ouverts</h2><div class=wrap><table id=o></table></div>
<h2>Apprentissage (amélioration continue)</h2><div id=ml class=mut></div><div class=wrap><table id=mc></table></div><div class=wrap><table id=mk></table></div>
<h2>Est-ce que la confiance marche ?</h2><div class=wrap><table id=b></table></div>
<h2>Résultats</h2><div class=wrap><table id=d></table></div>
<div id=modal><div><b id=mt></b><div class=mut id=mt2></div>
<label>Cote que tu as prise</label><input id=mo type=number step=0.01 min=1.01 inputmode=decimal>
<label>Mise ($)</label><input id=ms type=number step=1 min=1 inputmode=decimal>
<div id=madv class=note></div><div id=merr class=ko></div>
<div style="display:flex;gap:8px;justify-content:flex-end;margin-top:10px"><button onclick="closeM()">Annuler</button><button class=pri onclick="saveM()">Enregistrer</button></div></div></div>
<h2>Wallets notés</h2><div class=mut id=wm></div><div class=wrap><table id=w></table></div>
<script>
const E=s=>String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const f=(n,d=0)=>n==null?'–':Number(n).toLocaleString('fr-CH',{maximumFractionDigits:d,minimumFractionDigits:d});
const P=(x,d=0)=>x==null?'–':f(x*100,d)+' %';
const T=(e,h,r)=>e.innerHTML='<tr>'+h.map(x=>'<th>'+x+'</th>').join('')+'</tr>'+(r.length?r.map(x=>'<tr>'+x.map(y=>'<td>'+y+'</td>').join('')+'</tr>').join(''):'<tr><td colspan='+h.length+' class=mut>Rien pour l\\'instant</td></tr>');
const cc=c=>c>=55?'ok':c>=40?'mid':'ko';
const C=r=>'<span class="conf '+cc(r.confidence)+'">'+f(r.confidence)+' %</span><br><span class=mut>'+E(r.label)+'</span>';
const S=s=>'<div class=bar><i style="width:'+Math.max(0,Math.min(100,s))+'%;background:var(--'+(s>=60?'ok':s>=40?'mid':'ko')+')"></i></div>'+f(s);
const W=d=>d.map(x=>'<span class=chip>'+E(x.name&&x.name.length<30?x.name:x.w.slice(0,8)+'…')+' · score '+f(x.score)+
  ' · '+(x.ratio>=1?'×'+f(x.ratio,1):'×'+f(x.ratio,2))+' d\\'habitude · $'+f(x.stake)+(x.winrate!=null?' · réussite '+P(x.winrate):'')+(x.twin?' · <b>jumeau</b>':'')+'</span>').join('<br>');
const D2=ts=>ts?new Date(ts*1000).toLocaleString('fr-CH',{weekday:'short',day:'2-digit',month:'2-digit',hour:'2-digit',minute:'2-digit'}):'–';
const V=x=>x==null?'<span class=mut>–</span>':'<span class='+(x>0?'ok':x<0?'ko':'mid')+'>'+(x>0?'+':'')+f(x*100,1)+' %</span>';
const ok=(v,t)=>'<span class='+(v>=0?'ok':'ko')+'>'+t+'</span>';

let MY=null,PK={},CUR=null;
const $$=(v,d=2)=>(v<0?'−':'+')+'$'+f(Math.abs(v),d);
async function api(p,b){const r=await fetch(p,b?{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(b)}:{cache:'no-store'});
  let j={};try{j=await r.json()}catch(e){} if(!r.ok)throw new Error(j.error||('erreur '+r.status));return j;}
const FB=r=>{PK[r.id]=r;if(!MY)return '';const n=MY.bets.filter(b=>b.pick_id==r.id).length;
  return '<button data-id="'+E(r.id)+'" onclick="openM(this.dataset.id)">'+(n?'✓ Suivi':'Je l’ai suivi')+'</button>'+(r.status=='open'?'<br><span class=mut>'+ADV(r).short+'</span>':'');};
function ADV(r,odds){const bal=MY&&MY.balance;odds=odds||(1/r.entry);
  if(!bal)return {stake:null,short:'',txt:'Indique ton capital de départ dans « Mon suivi » pour avoir une mise conseillée.'};
  const p=r.p_live!=null?r.p_live:r.p_model;
  if(p==null){const st=bal*0.01;return {stake:st,short:'conseil : $'+f(st),txt:'<b>Mise conseillée : $'+f(st)+'</b> (1 % de ton solde).<br>Le système n’a pas encore prouvé qu’il bat le marché : mise de test uniquement, ou rien du tout.'};}
  const k=(p*odds-1)/(odds-1);
  if(k<=0)return {stake:0,short:'conseil : ne pas miser',txt:'<b>Ne pas miser.</b> À cette cote, la proba estimée ('+P(p)+') ne laisse aucune value.'};
  const pct=Math.min(k*0.25,0.03),st=bal*pct;
  return {stake:st,short:'conseil : $'+f(st),txt:'<b>Mise conseillée : $'+f(st)+'</b> ('+f(pct*100,1)+' % de ton solde).<br>Proba estimée '+P(p)+', value '+V(p*odds-1)+'. Calcul : quart de Kelly, plafonné à 3 % du solde.'};}
function openM(id){const r=PK[id];if(!r)return;CUR=r;mt.textContent=r.title;mt2.textContent='Choix : '+r.outcome+' · cote du pick '+f(1/r.entry,2);
  mo.value=(1/r.entry).toFixed(2);const a=ADV(r);ms.value=a.stake?Math.round(a.stake):'';madv.innerHTML=a.txt;merr.textContent='';modal.style.display='flex';}
mo.oninput=()=>{if(CUR){const a=ADV(CUR,parseFloat(mo.value));madv.innerHTML=a.txt;}};
function closeM(){modal.style.display='none';CUR=null;}
async function saveM(){try{MY=await api('/api/mybets',{pick_id:CUR.id,odds:parseFloat(mo.value),stake:parseFloat(ms.value)});closeM();RM();L();}catch(e){merr.textContent=e.message;}}
async function setRes(id,v){try{MY=await api('/api/mybets/result',{id:id,result:v});RM();}catch(e){alert(e.message)}}
async function delB(id){if(!confirm('Supprimer ce pari de ton suivi ?'))return;try{MY=await api('/api/mybets/delete',{id:id});RM();L();}catch(e){alert(e.message)}}
async function setBk(){const v=parseFloat(document.getElementById('bk').value);try{MY=await api('/api/settings',{bankroll:v});RM();L();}catch(e){alert(e.message)}}
function CH(curve,base){if(!curve.length)return '<div class=mut>Le graphique apparaîtra après ton premier pari réglé.</div>';
  const pts=[0].concat(curve).map(c=>base+c),W=640,H=180,pad=34,mn=Math.min(...pts,base),mx=Math.max(...pts,base),rg=(mx-mn)||1;
  const X=i=>pad+(W-pad-8)*i/Math.max(pts.length-1,1),Y=v=>H-22-(H-40)*(v-mn)/rg;
  const line=pts.map((v,i)=>(i?'L':'M')+X(i).toFixed(1)+','+Y(v).toFixed(1)).join(' '),last=pts[pts.length-1],col=last>=base?'var(--ok)':'var(--ko)';
  return '<svg viewBox="0 0 '+W+' '+H+'" style="width:100%;max-width:760px;height:auto;margin:6px 0">'+
   '<line x1='+pad+' x2='+(W-8)+' y1='+Y(base)+' y2='+Y(base)+' stroke="var(--line)" stroke-dasharray="4 4"/>'+
   '<text x=2 y='+(Y(base)+4)+' font-size=11 fill="var(--mut)">'+f(base)+'</text>'+(Math.abs(Y(mx)-Y(base))>14?'<text x=2 y='+(Y(mx)+4)+' font-size=11 fill="var(--mut)">'+f(mx)+'</text>':'')+
   (Math.abs(Y(mn)-Y(base))>14?'<text x=2 y='+(Y(mn)+4)+' font-size=11 fill="var(--mut)">'+f(mn)+'</text>':'')+
   '<path d="'+line+'" fill=none stroke="'+col+'" stroke-width=2.5 stroke-linejoin=round />'+
   pts.map((v,i)=>i?'<circle cx='+X(i).toFixed(1)+' cy='+Y(v).toFixed(1)+' r=3 fill="'+col+'"/>':'').join('')+
   '<text x='+pad+' y='+(H-4)+' font-size=11 fill="var(--mut)">début</text><text x='+(W-8)+' y='+(H-4)+' font-size=11 fill="var(--mut)" text-anchor=end>pari n°'+curve.length+'</text></svg>';}
function RM(){if(!MY){mys.innerHTML='<div class=mut>Le suivi de tes paris est disponible quand le dashboard est servi par le scanner (serveur ou PC), pas sur une page statique.</div>';return;}
  const s=MY.stats,bk=MY.bankroll,bal=MY.balance;
  let h='<div class=mut>Capital de départ : <input id=bk type=number min=1 step=1 style="width:110px" value="'+(bk||'')+'"> $ <button onclick="setBk()">'+(bk?'Modifier':'Enregistrer')+'</button></div>';
  if(bk&&bal<bk*0.7)h+='<div class=warn><b>Ton solde a baissé de plus de 30 %.</b> Fais une pause : ne cherche pas à « te refaire » en misant plus. Reprends seulement si les statistiques du système restent bonnes.</div>';
  h+='<div class=note>Mises conseillées : 1 % du solde tant que le système n’a pas prouvé un avantage, puis une fraction prudente (quart de Kelly, 3 % maximum) selon la value estimée. Vouloir aller plus vite en misant plus augmente surtout le risque de tout perdre lors d’une mauvaise série.</div>';
  mys.innerHTML=h;
  myk.innerHTML=[['Solde',bal!=null?'$'+f(bal,0):'–'],['Profit',ok(s.profit,$$(s.profit))],['ROI',s.settled?ok(s.roi,f(s.roi,1)+' %'):'–'],
   ['Gagnés / perdus',s.wins+' / '+s.losses],['En cours',s.pending+(s.pending?' <span class=mut style="font-size:12px">($'+f(s.open_stake)+')</span>':'')],
   ['Cote moyenne',s.avg_odds?f(s.avg_odds,2):'–'],['Pire baisse',MY.max_drawdown<0?'<span class=ko>'+$$(MY.max_drawdown,0)+'</span>':'–']].map(x=>'<div class=k>'+x[0]+'<b>'+x[1]+'</b></div>').join('');
  mychart.innerHTML=CH(MY.curve,bk||0);
  const ST={won:'<span class=ok>Gagné</span>',lost:'<span class=ko>Perdu</span>',partial:'<span class=mid>Partiel</span>',void:'<span class=mut>Annulé</span>',pending:'<span class=mut>En cours</span>'};
  T(myt,['Date','Match','Choix','Ma cote','Cote du pick','Mise','Statut','Profit','Résultat',''],MY.bets.map(b=>[D2(b.created),E(b.title||'(pick supprimé)'),E(b.outcome||''),'<b>'+f(b.odds,2)+'</b>',
   b.pick_odds?f(b.pick_odds,2)+(b.odds>b.pick_odds*1.005?' <span class=ok>(mieux)</span>':b.odds<b.pick_odds*0.995?' <span class=ko>(moins bien)</span>':''):'–','$'+f(b.stake,2),ST[b.state],
   b.profit==null?'–':ok(b.profit,$$(b.profit)),
   '<select onchange="setRes('+b.id+',this.value)">'+[['auto','Auto'],['won','Gagné'],['lost','Perdu'],['void','Annulé']].map(o=>'<option value='+o[0]+(b.result==o[0]?' selected':'')+'>'+o[1]+'</option>').join('')+'</select>',
   '<button onclick="delB('+b.id+')" title="Supprimer">✕</button>']));}
async function LM(){try{MY=await api('/api/mybets')}catch(e){MY=null}RM();}
async function L(){if(MY===null)await LM();const D=await (await fetch('data.json?'+Date.now())).json();
up.textContent='Mis à jour : '+D.updated+' (UTC)';const t=D.total;
k.innerHTML=[['Picks ouverts',D.open.length],['Picks réglés',t.n],['Gagnés',t.wins+(t.n?' ('+f(t.wins/t.n*100)+' %)':'')],['ROI',f(t.roi,1)+' %'],['CLV moyen',t.clv_n?V(t.clv_avg):'–'],['Battent la clôture',t.clv_n?P(t.clv_beat)+' <span class=mut style="font-size:12px">('+t.clv_n+')</span>':'–'],['Profit ('+D.stake+' $/pick)',f(t.profit,1)+' $']].map(x=>'<div class=k>'+x[0]+'<b>'+x[1]+'</b></div>').join('');
const M=D.model||{};
const PE=r=>r.p_live!=null?'<b>'+P(r.p_live)+'</b><br><span class=mut>value</span> '+V(r.ev_live):'<span class=mut>en apprentissage</span>';
T(o,['Confiance','Proba estimée','Match','Choix','Coup d’envoi','Cote prise','Cote actuelle','Proba marché','Wallets (score · mise vs habitude)','Total misé','Mon pari'],
  D.open.sort((a,b)=>(b.ev_live??-9)-(a.ev_live??-9)||b.confidence-a.confidence).map(r=>[C(r),PE(r),E(r.title),'<b>'+E(r.outcome)+'</b>',D2(r.game_start),f(1/r.entry,2),
  r.close?f(1/r.close,2)+(r.clv!=null?'<br><span class=mut>clôture</span> '+V(r.clv):''):'–',P(r.entry),W(r.details),'$'+f(r.stake),FB(r)]));
ml.innerHTML=M.active?'<span class=ok><b>Actif</b></span> — appris sur <b>'+M.n+'</b> picks réglés. Sur des picks qu’il n’avait pas vus, il prédit <b>'+f(M.gain,1)+' % mieux</b> que le marché. Il se ré-entraîne à chaque scan.'
 :M.n<(M.need||50)?'<b>En apprentissage</b> : '+M.n+' / '+(M.need||50)+' picks réglés nécessaires. En attendant, seule la confiance de base est utilisée.'+(M.gain!=null?' (Pour l’instant : '+(M.gain>0?'+':'')+f(M.gain,1)+' % vs le marché.)':'')
 :'<span class=mid><b>Pas encore activé</b></span> : avec '+M.n+' picks, il ne prédit pas mieux que le marché ('+(M.gain>0?'+':'')+f(M.gain,1)+' %). Soit les signaux n’ont pas (encore) de valeur, soit il faut plus de données. Il réessaie à chaque scan.';
if(M.forward)ml.innerHTML+='<br>Test en conditions réelles : sur '+M.forward.n+' picks prédits <b>avant</b> le match, il annonçait '+f(M.forward.pred,1)+' gains, il y en a eu <b>'+f(M.forward.real,0)+'</b>'+(M.forward.model<M.forward.market?' — <span class=ok>meilleur que le marché</span>.':' — <span class=ko>pas meilleur que le marché</span>.');
T(mc,['Ce qui compte (appris sur les données)','Effet'],(M.coefs||[]).map(c=>[E(c.name),Math.abs(c.w)<.05?'<span class=mut>quasi nul</span>':'<span class='+(c.w>0?'ok':'ko')+'>'+(c.w>0?'▲ augmente':'▼ baisse')+' les chances</span> <span class=mut>('+(c.w>0?'+':'')+f(c.w,2)+')</span>']));
T(mk,['Proba estimée','Picks','Estimé','Réel','Marché'],(M.calib||[]).map(c=>[c.range,c.n,P(c.pred),'<b>'+P(c.real)+'</b>',P(c.market)]));
T(b,['Tranche de confiance','Picks réglés','Gagnés','Cote moyenne','ROI','CLV moyen','Battent la clôture'],D.buckets.map(x=>[E(x.name),x.n,x.n?x.wins+' ('+f(x.wins/x.n*100)+' %)':'–',x.n?f(x.avg_odds,2):'–',x.n?ok(x.roi,f(x.roi,1)+' %'):'–',x.clv_n?V(x.clv_avg):'–',x.clv_n?P(x.clv_beat)+' ('+x.clv_n+')':'–']));
T(document.getElementById('d'),['Confiance','Proba estimée','Match','Choix','Cote prise','CLV','Résultat','Profit','Mon pari'],D.done.map(r=>[C(r),r.p_model?P(r.p_model):'<span class=mut>–</span>',E(r.title),E(r.outcome),f(1/r.entry,2),V(r.clv),r.final>=.99?'<span class=ok>Gagné</span>':'<span class=ko>Perdu</span>',ok(r.profit,f(r.profit,2)+' $'),FB(r)]));
wm.textContent='Notes calculées sur les paris sport uniquement (vrais matchs). Seuls les wallets avec un score ≥ '+D.min_score+' et non teneurs de marché sont suivis. Réussite attendue = ce que les cotes payées laissaient prévoir ; edge = réussite réelle − attendue ; 2 côtés = part des matchs où il a misé sur les deux issues.';
T(w,['Score','Wallet','Sur nos picks','Paris sport (90 j)','Réussite','Attendue','Edge','ROI','Mise habituelle','Rang mois','Profit mois','Profit à vie'],
  D.wallets.map(r=>[S(r.score),'<a href="https://polymarket.com/profile/'+E(r.addr)+'" target=_blank rel=noopener>'+E(r.name&&r.name.length<30?r.name:r.addr.slice(0,10)+'…')+'</a>'+(r.mm?' <span class=ko>(teneur de marché, exclu)</span>':r.score<D.min_score?' <span class=mut>(non suivi)</span>':'')+(r.twins?' <span class=mid>(jumeau ×'+(r.twins+1)+')</span>':'')+'<br><span class=mut>2 côtés : '+P(r.both)+'</span>',
  r.track?f(r.track[1],0)+' / '+r.track[0]+'<br><span class=mut>attendu '+f(r.track[2],1)+'</span>':'<span class=mut>–</span>',
  r.n,P(r.winrate),P(r.expected),r.edge==null?'–':ok(r.edge,(r.edge>=0?'+':'')+f(r.edge*100,1)+' pts'),r.roi==null?'–':ok(r.roi,P(r.roi,1)),r.median_stake==null?'–':'$'+f(r.median_stake),r.rank_m,'$'+f(r.pnl_month),'$'+f(r.pnl_all)]));}
L();setInterval(()=>{LM();L();},60000);
</script></html>"""

# ---------------------------------------------------------------- main
class QuietHandler(SimpleHTTPRequestHandler):
    def log_message(self, *a): pass
    def _authorized(self):
        if not CFG["PASSWORD"]: return True
        h = self.headers.get("Authorization") or ""
        try: return h.startswith("Basic ") and base64.b64decode(h[6:]).decode().split(":", 1)[1] == CFG["PASSWORD"]
        except Exception: return False
    def _deny(self):
        self.send_response(401); self.send_header("WWW-Authenticate", 'Basic realm="PickScan"')
        self.send_header("Content-Length", "0"); self.end_headers()
    def _json(self, code, obj):
        body = json.dumps(obj).encode()
        self.send_response(code); self.send_header("Content-Type", "application/json")
        self.send_header("Cache-Control", "no-store"); self.send_header("Content-Length", str(len(body)))
        self.end_headers(); self.wfile.write(body)
    def do_GET(self):
        if not self._authorized(): return self._deny()
        path = self.path.split("?")[0]
        if path == "/api/mybets": return self._json(200, mybets_report())
        if path.endswith((".db", "history.json")): self.send_error(404); return
        super().do_GET()
    def do_POST(self):
        if not self._authorized(): return self._deny()
        origin = self.headers.get("Origin")
        if origin and origin.split("://", 1)[-1] != (self.headers.get("Host") or ""):   # anti-CSRF
            return self._json(403, dict(error="origine refusée"))
        if not (self.headers.get("Content-Type") or "").startswith("application/json"):
            return self._json(415, dict(error="JSON attendu"))
        try:
            n = int(self.headers.get("Content-Length") or 0)
            if n > 10000: raise ValueError("trop gros")
            data = json.loads(self.rfile.read(n) or b"{}")
            mybets_action(self.path.split("?")[0], data)
            return self._json(200, mybets_report())
        except ValueError as e: return self._json(400, dict(error=str(e)))
        except Exception as e: return self._json(500, dict(error=f"{type(e).__name__}: {e}"))
    def do_HEAD(self):
        if not self._authorized(): return self._deny()
        super().do_HEAD()

class QuietServer(ThreadingHTTPServer):
    daemon_threads = True
    def handle_error(self, request, client_address):
        if isinstance(sys.exc_info()[1], (BrokenPipeError, ConnectionResetError, ConnectionAbortedError)): return
        super().handle_error(request, client_address)

def serve():
    QuietServer((CFG["HOST"], CFG["PORT"]), partial(QuietHandler, directory=CFG["WEB"])).serve_forever()

def run_once():
    """Un seul passage à durée limitée puis on quitte (GitHub Actions). Le travail est sauvegardé au fur et à mesure."""
    global DEADLINE
    t0 = time.time(); budget = float(os.getenv("PICKSCAN_BUDGET", "720"))
    print(f"Démarrage (budget {budget/60:.0f} min).")
    con = db()
    DEADLINE = t0 + budget
    refresh_wallets(con, deadline=t0 + budget * 0.6)     # 60 % du temps pour l'analyse, le reste pour le scan
    n = scan(con); track_closing(con)
    DEADLINE = None                                       # on finit toujours : résultats + dashboard
    settle_deadline = time.time() + 120
    settle(con, settle_deadline); export(con)
    print(f"Réseau : {NET['ok']} requêtes OK, {NET['limited']} limitées par Polymarket, {NET['errors']} erreurs, "
          f"{NET['waited']:.0f} s d'attente." + (f" Dernière erreur : {LAST_ERR}" if LAST_ERR else ""))
    print(time.strftime("%H:%M:%S"), f"passage terminé en {(time.time() - t0)/60:.1f} min, {n} nouveau(x) pick(s)")

def main():
    if "--once" in sys.argv: return run_once()
    con = db(); export(con)
    threading.Thread(target=serve, daemon=True).start()
    print(f"Dashboard : http://{'127.0.0.1' if CFG['HOST'] in ('127.0.0.1', '0.0.0.0') else CFG['HOST']}:{CFG['PORT']}"
          + ("  (protégé par mot de passe)" if CFG["PASSWORD"] else "") + "   (Ctrl+C pour arrêter)")
    while True:
        try:
            refresh_wallets(con); export(con)     # ne refait le travail que si le classement a plus de 6 h
            n = scan(con); track_closing(con); settle(con); export(con)
            print(time.strftime("%H:%M:%S"), f"scan ok, {n} nouveau(x) pick(s)")
        except KeyboardInterrupt: break
        except Exception as e: print("erreur:", e)
        try: time.sleep(CFG["SCAN_EVERY"])
        except KeyboardInterrupt: break

if __name__ == "__main__":
    main()
