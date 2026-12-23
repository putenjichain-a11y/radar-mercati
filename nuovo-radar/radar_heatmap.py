#!/usr/bin/env python3
"""
radar_heatmap.py - [23/12/2026] dati della "Mappa del mercato" di Radar Mercati: S&P 500 e Nasdaq 100.

Lo chiama radar_sito.py alla fine di ogni giro e scrive _radar/heatmap.json. Se qualcosa non risponde
resta il file di prima: mai numeri inventati, e il resto del sito si aggiorna comunque.

Da dove arrivano i dati:
 - prezzi e variazioni: Yahoo Finance, 20 simboli per chiamata (circa 26 chiamate a giro)
 - numero di azioni: ultimo bilancio trimestrale su Yahoo, riletto una volta a settimana (radar_azioni.json).
   Capitalizzazione = azioni x prezzo attuale
 - elenco e settori dell'S&P 500: tabella pubblica datasets/s-and-p-500-companies su GitHub, riletta una volta
   a settimana (radar_sp500.json); se non risponde si usa l'ultima copia
 - elenco e settori del Nasdaq 100: AZIONI e SETTORI di radar_sito.py

Uso a mano (non tocca il sito):
    python radar_heatmap.py --prova file.json
"""
import csv, io, json, os, sys, time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import requests

QUI = os.path.dirname(os.path.abspath(__file__))
F_AZIONI = os.path.join(QUI, "radar_azioni.json")
F_SP500 = os.path.join(QUI, "radar_sp500.json")
ELENCO = "https://raw.githubusercontent.com/datasets/s-and-p-500-companies/main/data/constituents.csv"
SETTIMANA = 7 * 86400
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                    "(KHTML, like Gecko) Chrome/140.0 Safari/537.36"}

DOPPIE = {"GOOG", "FOX", "NWS"}  # seconda classe della stessa societa': resta solo GOOGL, FOXA, NWSA
# Yahoo da' le azioni in un'altra unita' rispetto al titolo quotato
FATTORE = {"BRK.B": 1500, "PDD": 0.25}  # Berkshire: azioni di classe A; PDD: 1 ADS = 4 azioni ordinarie

SETTORI_IT = {
    "Information Technology": "Tecnologia", "Communication Services": "Comunicazioni", "Consumer Discretionary": "Consumi discrezionali",
    "Consumer Staples": "Beni di prima necessità", "Financials": "Finanza", "Health Care": "Salute", "Industrials": "Industria",
    "Energy": "Energia", "Materials": "Materiali", "Utilities": "Utility", "Real Estate": "Immobiliare",
}
INDUSTRIE_IT = {
    "Advertising": "Pubblicità", "Aerospace & Defense": "Aerospazio e difesa", "Agricultural & Farm Machinery": "Macchine agricole",
    "Agricultural Products & Services": "Prodotti agricoli", "Air Freight & Logistics": "Corrieri e logistica", "Apparel Retail": "Negozi di abbigliamento",
    "Apparel, Accessories & Luxury Goods": "Abbigliamento e lusso", "Application Software": "Software applicativo",
    "Asset Management & Custody Banks": "Gestione patrimoni", "Automobile Manufacturers": "Case automobilistiche", "Automotive Parts & Equipment": "Componenti auto",
    "Automotive Retail": "Ricambi e vendita auto", "Biotechnology": "Biotecnologie", "Broadcasting": "TV e radio", "Broadline Retail": "Grande distribuzione online",
    "Building Products": "Prodotti per l'edilizia", "Cable & Satellite": "Cavo e satellite", "Cargo Ground Transportation": "Trasporto merci su strada",
    "Casinos & Gaming": "Casinò e gioco", "Commercial & Residential Mortgage Finance": "Mutui", "Commodity Chemicals": "Chimica di base",
    "Communications Equipment": "Apparati di rete", "Computer & Electronics Retail": "Negozi di elettronica", "Construction & Engineering": "Costruzioni e ingegneria",
    "Construction Machinery & Heavy Transportation Equipment": "Macchine movimento terra", "Construction Materials": "Materiali da costruzione",
    "Consumer Electronics": "Elettronica di consumo", "Consumer Finance": "Credito al consumo", "Consumer Staples Merchandise Retail": "Ipermercati",
    "Copper": "Rame", "Data Center REITs": "Data center", "Data Processing & Outsourced Services": "Servizi in outsourcing", "Distillers & Vintners": "Vini e liquori",
    "Distributors": "Distributori", "Diversified Banks": "Grandi banche", "Diversified Support Services": "Servizi alle imprese", "Electric Utilities": "Elettricità",
    "Electrical Components & Equipment": "Componenti elettrici", "Electronic Components": "Componenti elettronici", "Electronic Equipment & Instruments": "Strumenti elettronici",
    "Electronic Manufacturing Services": "Produzione elettronica", "Environmental & Facilities Services": "Rifiuti e ambiente",
    "Fertilizers & Agricultural Chemicals": "Fertilizzanti", "Financial Exchanges & Data": "Borse e dati finanziari", "Food Distributors": "Distribuzione alimentare",
    "Food Retail": "Supermercati", "Footwear": "Calzature", "Gas Utilities": "Gas", "Gold": "Oro", "Health Care Distributors": "Distribuzione farmaci",
    "Health Care Equipment": "Apparecchi medici", "Health Care Facilities": "Ospedali", "Health Care REITs": "Immobili sanitari", "Health Care Services": "Servizi sanitari",
    "Health Care Supplies": "Forniture mediche", "Health Care Technology": "Tecnologia sanitaria", "Heavy Electrical Equipment": "Impianti elettrici",
    "Home Improvement Retail": "Fai da te", "Homebuilding": "Costruttori di case", "Homefurnishing Retail": "Arredamento", "Hotel & Resort REITs": "Immobili alberghieri",
    "Hotels, Resorts & Cruise Lines": "Hotel e crociere", "Household Appliances": "Elettrodomestici", "Household Products": "Prodotti per la casa",
    "Human Resource & Employment Services": "Risorse umane", "IT Consulting & Other Services": "Consulenza informatica",
    "Independent Power Producers & Energy Traders": "Produttori di energia", "Industrial Conglomerates": "Conglomerati", "Industrial Gases": "Gas industriali",
    "Industrial Machinery & Supplies & Components": "Macchinari industriali", "Industrial REITs": "Immobili logistici", "Insurance Brokers": "Broker assicurativi",
    "Integrated Oil & Gas": "Grandi petrolifere", "Integrated Telecommunication Services": "Telefonia", "Interactive Home Entertainment": "Videogiochi",
    "Interactive Media & Services": "Internet e social", "Internet Services & Infrastructure": "Infrastruttura internet", "Investment Banking & Brokerage": "Banche d'affari",
    "Leisure Products": "Tempo libero", "Life & Health Insurance": "Assicurazioni vita", "Life Sciences Tools & Services": "Strumenti per la ricerca",
    "Managed Health Care": "Assicurazioni sanitarie", "Metal, Glass & Plastic Containers": "Contenitori", "Movies & Entertainment": "Cinema e intrattenimento",
    "Multi-Family Residential REITs": "Appartamenti", "Multi-Sector Holdings": "Holding", "Multi-Utilities": "Multiutility", "Multi-line Insurance": "Assicurazioni miste",
    "Office REITs": "Uffici", "Oil & Gas Equipment & Services": "Servizi petroliferi", "Oil & Gas Exploration & Production": "Estrazione petrolio e gas",
    "Oil & Gas Refining & Marketing": "Raffinazione", "Oil & Gas Storage & Transportation": "Oleodotti e gasdotti", "Other Specialized REITs": "Altri immobili",
    "Other Specialty Retail": "Negozi specializzati", "Packaged Foods & Meats": "Alimentari confezionati", "Paper & Plastic Packaging Products & Materials": "Imballaggi",
    "Passenger Airlines": "Compagnie aeree", "Passenger Ground Transportation": "Trasporto passeggeri", "Personal Care Products": "Cura della persona",
    "Pharmaceuticals": "Farmaceutica", "Property & Casualty Insurance": "Assicurazioni danni", "Publishing": "Editoria", "Rail Transportation": "Ferrovie",
    "Real Estate Services": "Servizi immobiliari", "Regional Banks": "Banche regionali", "Reinsurance": "Riassicurazione",
    "Research & Consulting Services": "Ricerca e consulenza", "Restaurants": "Ristoranti", "Retail REITs": "Centri commerciali", "Self-Storage REITs": "Depositi",
    "Semiconductor Materials & Equipment": "Macchinari per chip", "Semiconductors": "Semiconduttori", "Single-Family Residential REITs": "Case in affitto",
    "Soft Drinks & Non-alcoholic Beverages": "Bibite", "Specialized Consumer Services": "Servizi ai consumatori", "Specialty Chemicals": "Chimica specializzata",
    "Steel": "Acciaio", "Systems Software": "Software di sistema", "Technology Distributors": "Distribuzione tecnologica",
    "Technology Hardware, Storage & Peripherals": "Hardware e memorie", "Telecom Tower REITs": "Torri per telecomunicazioni", "Timber REITs": "Legname", "Tobacco": "Tabacco",
    "Trading Companies & Distributors": "Distribuzione industriale", "Transaction & Payment Processing Services": "Pagamenti", "Water Utilities": "Acqua",
    "Wireless Telecommunication Services": "Telefonia mobile",
}


def ora_z(ts=None):
    return datetime.fromtimestamp(ts or time.time(), timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def leggi(f):
    try:
        with open(f, encoding="utf-8") as h:
            return json.load(h)
    except Exception:
        return {}


def scrivi(f, d):
    tmp = f + ".tmp"
    with open(tmp, "w", encoding="utf-8") as h:
        json.dump(d, h, ensure_ascii=False, separators=(",", ":"))
    os.replace(tmp, f)


def yahoo(sym):
    return sym.replace(".", "-")


def elenco_sp500():
    """[[simbolo, nome, settore, industria]] in inglese come nella fonte. Riletto una volta a settimana."""
    c = leggi(F_SP500)
    if c.get("righe") and time.time() - c.get("t", 0) < SETTIMANA:
        return c["righe"]
    try:
        r = requests.get(ELENCO, headers=UA, timeout=20)
        r.raise_for_status()
        r.encoding = "utf-8"
        righe = [[x["Symbol"].strip(), x["Security"].strip(), x["GICS Sector"].strip(), x["GICS Sub-Industry"].strip()]
                 for x in csv.DictReader(io.StringIO(r.text))]
        if len(righe) >= 480 and all(x[2] in SETTORI_IT for x in righe):
            scrivi(F_SP500, {"t": int(time.time()), "righe": righe})
            return righe
        print("mappa: elenco S&P 500 inatteso (%d righe), tengo quello di prima" % len(righe))
    except Exception as e:  # noqa: BLE001
        print("mappa: elenco S&P 500 non riletto:", str(e)[:100])
    return c.get("righe") or []


def split_dopo(sym, giorno):
    """Moltiplicatore degli split avvenuti dopo il giorno del bilancio (8 per un 8:1). Il prezzo e' gia' dopo lo split,
    le azioni del bilancio no. I rapporti vicini a 1 sono rettifiche per scorpori, non split: ignorati."""
    r = requests.get("https://query1.finance.yahoo.com/v8/finance/chart/" + yahoo(sym),
                     params={"interval": "1d", "range": "1y", "events": "split"}, headers=UA, timeout=20)
    r.raise_for_status()
    k = 1.0
    for x in ((r.json()["chart"]["result"][0].get("events") or {}).get("splits") or {}).values():
        q = float(x["numerator"]) / float(x["denominator"])
        if ora_z(x["date"])[:10] > giorno and not 0.8 < q < 1.25:
            k *= q
    return k


def azioni_di(sym):
    """Numero di azioni dell'ultimo trimestre pubblicato, corretto per gli split successivi. None se Yahoo non lo da'."""
    ora = int(time.time())
    try:
        r = requests.get("https://query1.finance.yahoo.com/ws/fundamentals-timeseries/v1/finance/timeseries/" + yahoo(sym),
                         params={"symbol": yahoo(sym), "type": "quarterlyOrdinarySharesNumber", "period1": ora - 500 * 86400, "period2": ora},
                         headers=UA, timeout=20)
        r.raise_for_status()
        for x in r.json()["timeseries"]["result"]:
            v = [y for y in x.get("quarterlyOrdinarySharesNumber") or [] if y]
            if v:
                u = max(v, key=lambda y: y["asOfDate"])
                n = float(u["reportedValue"]["raw"])
                return n * FATTORE.get(sym, 1) * split_dopo(sym, u["asOfDate"]) if n > 0 else None
    except Exception:
        pass
    return None


def azioni(prezzi):
    """prezzi = {simbolo: ultimo prezzo}. Ritorna {simbolo: numero di azioni}.
    Rilegge quelle piu' vecchie di una settimana e quelle il cui prezzo e' cambiato di colpo (probabile split);
    se una lettura fallisce tiene il valore di prima e riprova il giorno dopo."""
    c, ora = leggi(F_AZIONI), time.time()

    def da_rileggere(s):
        x = c.get(s) or {}
        eta = ora - x.get("t", 0)
        if not x.get("n"):
            return eta > 86400
        return eta > SETTIMANA or not 0.6 < prezzi[s] / (x.get("p") or prezzi[s]) < 1.67
    lista = [s for s in prezzi if da_rileggere(s)]
    if lista:
        with ThreadPoolExecutor(max_workers=4) as ex:
            for s, n in zip(lista, ex.map(azioni_di, lista)):
                vecchio = c.get(s) or {}
                if n:
                    c[s] = {"n": n, "p": prezzi[s], "t": int(ora)}
                else:  # riprova fra un giorno
                    c[s] = {"n": vecchio.get("n"), "p": vecchio.get("p"), "t": int(ora - (SETTIMANA - 86400 if vecchio.get("n") else 0))}
        scrivi(F_AZIONI, c)
        print("mappa: numero di azioni riletto per %d titoli" % len(lista))
    return {s: c[s]["n"] for s in prezzi if (c.get(s) or {}).get("n")}


def quote(simboli):
    """{simbolo: meta di Yahoo}, 20 simboli per chiamata (e' il massimo accettato)."""
    def blocco(b):
        for giro in range(2):
            try:
                r = requests.get("https://query1.finance.yahoo.com/v7/finance/spark",
                                 params={"symbols": ",".join(yahoo(s) for s in b), "range": "1d", "interval": "1d"}, headers=UA, timeout=20)
                r.raise_for_status()
                return {x["symbol"]: x["response"][0]["meta"] for x in r.json()["spark"]["result"] if x.get("response")}
            except Exception:
                if giro == 0:
                    time.sleep(2)
        return {}
    out = {}
    with ThreadPoolExecutor(max_workers=3) as ex:
        for d in ex.map(blocco, [simboli[i:i + 20] for i in range(0, len(simboli), 20)]):
            out.update(d)
    return {s: out[yahoo(s)] for s in simboli if yahoo(s) in out}


def calcola(D, ndx, settore_ndx):
    """ndx = [(simbolo, nome)] del Nasdaq 100, settore_ndx = {simbolo: settore del radar}. None se i dati non bastano."""
    titoli = {}
    for sym, nome, sett, ind in elenco_sp500():
        if sym not in DOPPIE:
            nome = nome.split(" (")[0]
            titoli[sym] = {"s": sym, "n": nome, "i": "S", "g": SETTORI_IT[sett], "d": INDUSTRIE_IT.get(ind, ind)}
    n_sp = len(titoli)
    for sym, nome in ndx:
        x = titoli.setdefault(sym, {"s": sym, "n": nome, "i": ""})
        x["i"] += "N"
        x["n"] = nome
        x["t"] = settore_ndx.get(sym, "Altro")
    simboli = list(titoli)
    q = quote(simboli)
    az = azioni({s: float(m["regularMarketPrice"]) for s, m in q.items() if m.get("regularMarketPrice")})
    # titoli gia' scaricati dal radar: stesso pre-market/after-hours mostrato nel resto della pagina, e riserva per le azioni
    radar = {x["sym"]: x for x in (D.get("prezzi") or {}).get("items", []) if x.get("gruppo") == "azione"}
    items, ultimo = [], 0
    for sym, x in titoli.items():
        m, r = q.get(sym) or {}, radar.get(sym) or {}
        last, prev = m.get("regularMarketPrice"), m.get("previousClose") or m.get("chartPreviousClose")
        n = az.get(sym) or (r["cap"] / r["last"] if r.get("cap") and r.get("last") else None)
        if not last or not prev or not n:
            continue
        x["l"], x["p"], x["c"] = round(float(last), 2), round((float(last) / float(prev) - 1) * 100, 2) + 0.0, round(n * float(last) / 1e6) * 1000000
        if r.get("ext"):
            x["e"] = [r["ext"]["tipo"], r["ext"]["last"], r["ext"]["pct"]]
        ultimo = max(ultimo, m.get("regularMarketTime") or 0)
        items.append(x)
    n_s, n_n = sum("S" in x["i"] for x in items), sum("N" in x["i"] for x in items)
    print("mappa:   %d di %d titoli dell'S&P 500, %d di %d del Nasdaq 100" % (n_s, n_sp, n_n, len(ndx)))
    if n_s < 450 or n_n < 90:
        print("mappa: dati incompleti, tengo la mappa di prima")
        return None
    return {"aggiornato": ora_z(ultimo), "fonte": "Yahoo Finance, azioni dall'ultimo bilancio trimestrale", "items": items}


def aggiorna(repo, D, ndx, settore_ndx):
    """Chiamata da radar_sito.py: scrive heatmap.json e completa le capitalizzazioni mancanti dentro D."""
    m = calcola(D, ndx, settore_ndx)
    if not m:
        return False
    cap = {x["s"]: x["c"] for x in m["items"]}
    for x in (D.get("prezzi") or {}).get("items", []):
        if x.get("gruppo") == "azione" and not x.get("cap") and cap.get(x["sym"]):
            x["cap"] = cap[x["sym"]]
    scrivi(os.path.join(repo, "heatmap.json"), m)
    return True


if __name__ == "__main__":
    if len(sys.argv) != 3 or sys.argv[1] != "--prova":
        sys.exit(__doc__)
    import radar_sito as rs
    mappa = calcola({}, [a for a in rs.AZIONI if a[0] not in rs.FUORI_NDX], rs.SETTORE_DI)
    if mappa:
        scrivi(sys.argv[2], mappa)
