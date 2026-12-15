"""Lekboten: ett eget 30-dagarstest med 500 låtsaskronor, bredvid den vanliga boten.

ENDAST LÅTSASPENGAR. Filen innehåller ingen kod som kan lägga riktiga ordrar.

Regler (timljus, 20 mynt):
  KÖP   när timmen stänger över föregående 168 timmars högsta OCH volymen
        (snitt 6 h) är minst 3 gånger veckosnittet. 25 % av kapitalet, max 3 mynt.
  SÄLJ  när priset fallit 7 % från högsta nivån sedan köpet (kollas var 30:e sekund).
  SPÄRR inga nya köp resten av dagen vid -10 %, inga fler köp alls vid -30 %.

Historiktest jan 2024 - dec 2026 med avgifter: -8 % totalt. En typisk 30-dagarsperiod
slutade mellan -31 och +40 kr. Det här är ett test, inte en vinstmaskin.

Boten har eget konto i state["lek"] och rör aldrig den vanliga botens pengar.
Ny omgång: ändra LEK_ROUND i Render (till exempel till 2).
"""
from __future__ import annotations

import logging
import os
import threading
import time
from datetime import datetime, timezone
from typing import Any

from fastapi.responses import HTMLResponse

log = logging.getLogger("lekbot")

START_SEK = 500.0
DAYS = 30
ROUND = os.getenv("LEK_ROUND", "1").strip() or "1"
HIGH_HOURS = 168
VOLUME_MULT = 3.0
TRAIL = 0.07
MAX_POSITIONS = 3
SHARE = 0.25
COOLDOWN = 6 * 3600
DAY_STOP = 0.10
TOTAL_STOP = 0.30
TICK_SECONDS = 30
FRESH_SECONDS = 20 * 60  # köp bara på en timme som nyss stängt

core: Any = None  # main.py:s namnrymd, sätts i attach()
_thread: threading.Thread | None = None
_runtime: dict[str, Any] = {"last_tick": None, "last_error": None}


def _day(ts: float) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%d")


def _new(now: float) -> dict[str, Any]:
    return {"round": ROUND, "started": now, "cash": START_SEK, "fees": 0.0, "positions": {}, "trades": [],
            "last_sell": {}, "history": [], "log": [], "near": [], "btc_qty": None, "btc_price": None,
            "last_hour": 0, "day": _day(now), "day_start": START_SEK, "day_halt": False,
            "total_halt": False, "finished": None, "scans": 0}


def _lek(now: float) -> dict[str, Any]:
    """Hämtas alltid på nytt ur state, eftersom main byter innehåll vid övertagandet."""
    lek = core.state.get("lek")
    if not isinstance(lek, dict) or lek.get("round") != ROUND:
        lek = core.state["lek"] = _new(now)
        _say(lek, now, "Testet startade med 500 låtsaskronor.")
    return lek


def _say(lek: dict[str, Any], now: float, text: str) -> None:
    lek["log"] = ([{"t": now, "text": text}] + lek["log"])[:60]


def equity(lek: dict[str, Any]) -> float:
    return lek["cash"] + sum(p["qty"] * p["price"] for p in lek["positions"].values())


def _costs() -> tuple[float, float]:
    return core.FEE_RATE, core.ESTIMATED_SPREAD_SLIPPAGE_PCT / 200.0


def buy(lek: dict[str, Any], sym: str, usd: float, fx: float, volume: float, now: float) -> bool:
    fee_rate, slip = _costs()
    amount = min(lek["cash"], equity(lek) * SHARE)  # inklusive avgift
    if amount < 10 or sym in lek["positions"] or len(lek["positions"]) >= MAX_POSITIONS:
        return False
    gross = amount / (1 + fee_rate)
    price = usd * fx * (1 + slip)
    lek["cash"] -= amount
    lek["fees"] += amount - gross
    lek["positions"][sym] = {"qty": gross / price, "cost": amount, "entry": price, "high": usd * fx,
                             "price": usd * fx, "opened": now}
    lek["trades"].append({"t": now, "side": "KÖP", "symbol": sym, "sek": round(amount, 2), "pnl": None})
    _say(lek, now, f"Köpte {sym} för {amount:.0f} kr. Nytt veckohögsta och {volume:.1f} gånger normal volym.")
    core.notify(f"LEKBOT KÖP {sym}", f"Köpte {sym} för {amount:.0f} låtsaskronor. Säljer vid 7 % fall från toppen.",
                "game_die")
    return True


def sell(lek: dict[str, Any], sym: str, usd: float, fx: float, why: str, now: float) -> None:
    fee_rate, slip = _costs()
    pos = lek["positions"].pop(sym)
    gross = pos["qty"] * usd * fx * (1 - slip)
    net = gross * (1 - fee_rate)
    pnl = net - pos["cost"]
    lek["cash"] += net
    lek["fees"] += gross - net
    lek["last_sell"][sym] = now
    lek["trades"].append({"t": now, "side": "SÄLJ", "symbol": sym, "sek": round(net, 2), "pnl": round(pnl, 2)})
    _say(lek, now, f"Sålde {sym}: {pnl:+.2f} kr. {why}")
    core.notify(f"LEKBOT SÄLJ {sym}: {pnl:+.2f} kr", f"{why} Kontot: {equity(lek):.0f} av 500 låtsaskronor.",
                "game_die")


def signal(rows: list[list[float]]) -> dict[str, Any] | None:
    """rows: stängda timljus [tid, lägsta, högsta, öppning, stängning, volym], äldst först."""
    if len(rows) < HIGH_HOURS + 1:
        return None
    last = rows[-1]
    top = max(r[2] for r in rows[-HIGH_HOURS - 1:-1])
    week = sum(r[5] for r in rows[-HIGH_HOURS:]) / HIGH_HOURS
    volume = sum(r[5] for r in rows[-6:]) / 6 / week if week > 0 else 0.0
    return {"hour": int(last[0]), "close": last[4], "to_high": (top / last[4] - 1) * 100,
            "volume": volume, "buy": last[4] > top and volume > VOLUME_MULT}


def _price(sym: str) -> float | None:
    return core._live_price_usd(sym, None)


def tick(now: float | None = None) -> None:
    """Ett varv: kolla stoppar, och leta köp en gång per stängd timme."""
    now = time.time() if now is None else now
    with core.lock:
        lek = _lek(now)
        if lek["finished"]:
            return
        held = list(lek["positions"])
        hour = int(now // 3600) * 3600 - 3600  # starttid för senast stängda timmen
        scan_due = lek["last_hour"] < hour
    # Nätverk utanför låset, så att den vanliga boten aldrig får vänta.
    fx, _ = core.get_fx_usd_sek()
    prices = {s: _price(s) for s in dict.fromkeys(held + ["BTC"])}
    found: dict[str, dict[str, Any]] = {}
    if scan_due:
        for sym in core.universe_symbols("wide"):
            try:
                s = signal(core.get_candles(sym))
                if s:
                    found[sym] = s
            except Exception as exc:
                log.debug("lekbot %s: %s", sym, exc)
            core_sleep(0.15)
        # Timmen är klar först när den nya stängda timmen faktiskt har publicerats.
        done = sum(s["hour"] >= hour for s in found.values()) >= 10
        for sym, s in found.items():
            if s["buy"] and s["hour"] == hour:
                prices.setdefault(sym, _price(sym))
    with core.lock:
        lek = _lek(now)
        changed = False
        if lek["btc_qty"] is None and prices.get("BTC"):
            fee_rate, slip = _costs()
            lek["btc_qty"] = START_SEK / (1 + fee_rate) / (prices["BTC"] * fx * (1 + slip))
            changed = True
        if prices.get("BTC"):
            lek["btc_price"] = prices["BTC"] * fx
        for sym, pos in list(lek["positions"].items()):
            usd = prices.get(sym)
            if not usd:
                continue
            pos["price"] = usd * fx
            pos["high"] = max(pos["high"], pos["price"])
            if pos["price"] <= pos["high"] * (1 - TRAIL):
                sell(lek, sym, usd, fx, "Priset föll 7 % från toppen.", now)
                changed = True
        if lek["day"] != _day(now):
            lek.update({"day": _day(now), "day_start": equity(lek), "day_halt": False})
        eq = equity(lek)
        if not lek["day_halt"] and eq <= lek["day_start"] * (1 - DAY_STOP):
            lek["day_halt"] = True
            _say(lek, now, "Dagsspärr: ner 10 % i dag, inga fler köp förrän i morgon.")
        if not lek["total_halt"] and eq <= START_SEK * (1 - TOTAL_STOP):
            lek["total_halt"] = True
            _say(lek, now, "Slutspärr: ner 30 % totalt, inga fler köp i den här omgången.")
            core.notify("LEKBOT STOPP", "Ner 30 % totalt. Inga fler köp i den här omgången.", "warning")
        if now - lek["started"] >= DAYS * 86400:
            for sym in list(lek["positions"]):
                if prices.get(sym):
                    sell(lek, sym, prices[sym], fx, "Testet är slut.", now)
            if not lek["positions"]:
                lek["finished"] = now
                btc = (lek["btc_qty"] or 0) * (lek["btc_price"] or 0)
                _say(lek, now, f"30 dagar klara: {equity(lek):.0f} kr. Bitcoin hade gett {btc:.0f} kr.")
                core.notify("LEKBOT KLAR", f"500 kr blev {equity(lek):.0f} kr. Bitcoin hade gett {btc:.0f} kr.",
                            "checkered_flag")
            changed = True
        elif scan_due and found:
            order = sorted(found.items(), key=lambda x: -x[1]["volume"])
            if not (lek["day_halt"] or lek["total_halt"]) and now - (hour + 3600) <= FRESH_SECONDS:
                for sym, s in order:
                    if (s["buy"] and s["hour"] == hour and prices.get(sym) and lek["last_hour"] < hour
                            and now - lek["last_sell"].get(sym, 0) >= COOLDOWN):
                        changed = buy(lek, sym, prices[sym], fx, s["volume"], now) or changed
            near = sorted(found.items(), key=lambda x: max(0.0, x[1]["to_high"]) / 5
                          + max(0.0, VOLUME_MULT - x[1]["volume"]) / VOLUME_MULT)
            lek["near"] = [{"symbol": k, "to_high": round(s["to_high"], 2), "volume": round(s["volume"], 2)}
                           for k, s in near if k not in lek["positions"]][:5]
            lek["scans"] += 1
            if done or now - (hour + 3600) > 600:
                lek["last_hour"] = hour
        if not lek["history"] or now - lek["history"][-1][0] >= 1800 or changed:
            btc = lek["btc_qty"] * lek["btc_price"] if lek["btc_qty"] and lek["btc_price"] else START_SEK
            lek["history"].append([int(now), round(equity(lek), 2), round(btc, 2)])
            lek["history"] = lek["history"][-2000:]
        if changed:
            core.save_state(force=True)


def core_sleep(seconds: float) -> None:
    core.stop_event.wait(seconds)


def _loop() -> None:
    core.handover_done.wait()
    while not core.stop_event.is_set():
        try:
            tick()
            _runtime.update({"last_tick": time.time(), "last_error": None})
        except Exception as exc:
            _runtime["last_error"] = str(exc)[:200]
            log.warning("Lekboten: %s", exc)
        core.stop_event.wait(TICK_SECONDS)


def payload() -> dict[str, Any]:
    now = time.time()
    with core.lock:
        lek = core.state.get("lek")
        if not isinstance(lek, dict) or lek.get("round") != ROUND:
            return {"ready": False}
        eq = equity(lek)
        btc = lek["btc_qty"] * lek["btc_price"] if lek["btc_qty"] and lek["btc_price"] else None
        sells = [t for t in lek["trades"] if t["side"] == "SÄLJ"]
        return {
            "ready": True, "mode": "PAPER ONLY", "round": lek["round"], "equity": round(eq, 2),
            "pnl": round(eq - START_SEK, 2), "btc": round(btc, 2) if btc else None,
            "cash": round(lek["cash"], 2), "fees": round(lek["fees"], 2), "days": DAYS,
            "day": min(DAYS, int(((lek["finished"] or now) - lek["started"]) // 86400) + 1),
            "finished": bool(lek["finished"]), "halt": "total" if lek["total_halt"] else "day" if lek["day_halt"] else None,
            "closed": len(sells), "wins": sum(t["pnl"] > 0 for t in sells),
            "positions": [{"symbol": k, "value": round(p["qty"] * p["price"], 2),
                           "pnl": round(p["qty"] * p["price"] - p["cost"], 2),
                           "to_stop": round((1 - p["high"] * (1 - TRAIL) / p["price"]) * 100, 1),
                           "hours": round((now - p["opened"]) / 3600, 1)} for k, p in lek["positions"].items()],
            "near": list(lek["near"]), "trades": lek["trades"][-40:][::-1], "log": lek["log"][:20],
            "history": list(lek["history"]), "last_hour": lek["last_hour"], **_runtime,
        }


def _start() -> None:
    global _thread
    if _thread is None or not _thread.is_alive():
        _thread = threading.Thread(target=_loop, name="lekbot", daemon=True)
        _thread.start()


def attach(namespace: Any) -> None:
    """Kopplas in från main.py. Lägger till sidan /lek, /api/lek och en egen tråd."""
    global core
    core = namespace
    core.app.add_api_route("/api/lek", payload, methods=["GET"])
    core.app.add_api_route("/lek", lambda: HTMLResponse(PAGE), methods=["GET"], response_class=HTMLResponse)
    core.app.router.on_startup.append(_start)


PAGE = """<!doctype html><html lang="sv"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><meta name="theme-color" content="#0b1020">
<title>Lekboten</title><style>
:root{color-scheme:dark;--panel:#111a2b;--line:#27364d;--muted:#9cabc4;--text:#edf3ff;--green:#5ce0ac;--red:#ff7f8c;--amber:#ffd27d}
*{box-sizing:border-box}body{margin:0;background:#080d19;color:var(--text);font:16px/1.45 system-ui,sans-serif}
main{max-width:640px;margin:auto;padding:18px 16px 40px}a{color:#a9c1ff}h1{font-size:24px;margin:10px 0 2px}h2{font-size:17px;margin:0 0 8px}
.m{color:var(--muted);font-size:14px}.big{font-size:46px;font-weight:800;letter-spacing:-.03em;line-height:1.1;margin-top:18px}
.pos{color:var(--green)}.neg{color:var(--red)}.box{background:var(--panel);border:1px solid var(--line);border-radius:14px;padding:15px;margin-top:14px}
.row{display:flex;justify-content:space-between;gap:12px;padding:9px 0;border-top:1px solid var(--line)}.row:first-of-type{border-top:0}
.row>:last-child:not(:first-child){text-align:right;white-space:nowrap}.warn{color:var(--amber);margin-top:10px}svg{width:100%;height:170px;display:block}
.key{display:flex;gap:18px;font-size:14px;color:var(--muted);margin-top:8px}.key i{display:inline-block;width:14px;height:3px;vertical-align:middle;margin-right:6px}
</style></head><body><main><a href="/">Till vanliga boten</a><h1>Lekboten</h1>
<div class="m" id="sub">Hämtar…</div><div class="big" id="eq">500 kr</div><div id="vs" class="m"></div><div class="warn" id="warn" hidden></div>
<div class="box"><svg id="chart" viewBox="0 0 600 170" preserveAspectRatio="none" role="img" aria-label="Lekboten jämfört med bitcoin"></svg>
<div class="key"><span><i style="background:#5ce0ac"></i>Lekboten</span><span><i style="background:#ffd27d"></i>Bara köpt bitcoin</span></div></div>
<div class="box"><h2>Äger just nu</h2><div id="pos"></div></div>
<div class="box"><h2>Närmast ett köp</h2><div class="m">Köper över veckans högsta om volymen är minst 3 gånger den normala.</div><div id="near"></div></div>
<div class="box"><h2>Händelser</h2><div id="log"></div></div>
<div class="box"><h2>Vad du kan vänta dig</h2><div class="m">I historiken 2024 till 2026 slutade 30 dagar oftast mellan 469 och 540 kr, med 492 kr som mittvärde. Avgifter är inräknade. Allt sker med låtsaspengar.</div></div>
</main><script>
const $=i=>document.getElementById(i),kr=(x,d=0)=>x.toLocaleString('sv-SE',{minimumFractionDigits:d,maximumFractionDigits:d})+' kr',
sg=x=>(x>0?'+':'')+kr(x,2),cl=x=>x>0?'pos':x<0?'neg':'',row=(a,b,c='')=>`<div class="row"><div>${a}</div><div class="${c}">${b}</div></div>`,
tid=t=>new Date(t*1000).toLocaleString('sv-SE',{day:'numeric',month:'short',hour:'2-digit',minute:'2-digit'});
function draw(h){if(h.length<2){$('chart').innerHTML='<text x="300" y="90" fill="#9cabc4" text-anchor="middle" font-size="18">Kurvan kommer om en stund</text>';return}
const v=h.flatMap(p=>[p[1],p[2]]).concat(500);let lo=Math.min(...v),hi=Math.max(...v);const pad=Math.max(2,(hi-lo)*.1);lo-=pad;hi+=pad;
const t0=h[0][0],t1=h[h.length-1][0],X=t=>(t-t0)/(t1-t0||1)*600,Y=y=>170-(y-lo)/(hi-lo)*170,
L=(k,c)=>`<polyline fill="none" stroke="${c}" stroke-width="2.5" vector-effect="non-scaling-stroke" points="${h.map(p=>X(p[0]).toFixed(1)+','+Y(p[k]).toFixed(1)).join(' ')}"/>`;
$('chart').innerHTML=`<line x1="0" x2="600" y1="${Y(500)}" y2="${Y(500)}" stroke="#3b4c69" stroke-dasharray="4 5" vector-effect="non-scaling-stroke"/>`+L(2,'#ffd27d')+L(1,'#5ce0ac')}
async function go(){try{const d=await(await fetch('/api/lek',{cache:'no-store'})).json();
if(!d.ready){$('sub').textContent='Startar. Det kan ta upp till fem minuter efter en uppdatering.';return}
$('sub').textContent=(d.finished?'Testet är klart':`Dag ${d.day} av ${d.days}`)+` · ${d.closed} avslutade affärer, ${d.wins} med vinst · låtsaspengar`;
$('eq').textContent=kr(d.equity,2);$('eq').className='big '+cl(d.pnl);
$('vs').textContent=`${sg(d.pnl)} sedan start. `+(d.btc?`Bitcoin hade gett ${kr(d.btc,2)}. `:'')+`Avgifter: ${kr(d.fees,2)}.`;
const w=d.last_error?'Hämtar inte kurser just nu. Försöker igen automatiskt.':d.halt==='total'?'Slutspärren är aktiv: ner 30 %, inga fler köp.':d.halt==='day'?'Dagsspärren är aktiv: inga fler köp i dag.':'';
$('warn').hidden=!w;$('warn').textContent=w;draw(d.history);
$('pos').innerHTML=d.positions.map(p=>row(`<b>${p.symbol}</b> ${kr(p.value)}<div class="m">${p.to_stop} % kvar till stoppen</div>`,sg(p.pnl),cl(p.pnl))).join('')||'<div class="m">Inget just nu. Boten letar nya köp varje timme.</div>';
$('near').innerHTML=d.near.map(n=>row(`<b>${n.symbol}</b>`,(n.to_high>0?n.to_high.toLocaleString('sv-SE')+' % till toppen':'över toppen')+`<div class="m">volym ${n.volume.toLocaleString('sv-SE')} av 3</div>`)).join('')||'<div class="m">Fylls på efter första genomgången.</div>';
$('log').innerHTML=d.log.map(e=>`<div class="row"><div>${e.text}<div class="m">${tid(e.t)}</div></div></div>`).join('');
}catch(e){$('warn').hidden=false;$('warn').textContent='Når inte boten just nu. Försöker igen.'}}
go();setInterval(go,30000);
</script></body></html>"""
