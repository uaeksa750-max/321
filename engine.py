#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
╔══════════════════════════════════════════════════════════════╗
║          R I S K Y - X   P R E M I U M  E D I T I O N       ║
║                 Developed by  R I S K Y - X                  ║
║                  © 2026  All Rights Reserved                  ║
╠══════════════════════════════════════════════════════════════╣
║  ✅  Custom Canvas Chart  (smooth, no library dependency)     ║
║  ✅  Liquidity Sweep  (Pine Script v6 port)                   ║
║  ✅  Moving Average  (configurable period & color)            ║
║  ✅  WebSocket Heartbeat  (45 s auto-reconnect)               ║
║  ✅  Thread-Safe UI Queue  (flood-protected)                  ║
║  ✅  Multi-pair watching  + pop-up alerts                     ║
║  ✅  Animated premium login page                              ║
║  ✅  Full settings panel  (candle colors, indicators)         ║
║  ✅  Clean chart  (zone percentages visible, no dots)         ║
║  ✅  HD 160 FPS rendering pipeline                            ║
╚══════════════════════════════════════════════════════════════╝
"""

import asyncio
import threading
import time
import re
import os
import sys
import eel
import traceback
from queue import Queue

# ═══════════════════════════════════════════════
#  BASE DIR  (works both as a .py script AND as a
#  frozen PyInstaller .exe — always resolves next
#  to the exe/script, never a temp extraction dir)
# ═══════════════════════════════════════════════
if getattr(sys, 'frozen', False):
    BASE_DIR = os.path.dirname(sys.executable)
else:
    BASE_DIR = os.path.dirname(os.path.abspath(__file__))
os.chdir(BASE_DIR)

try:
    from pyquotex.stable_api import Quotex
except ImportError:
    print("\n❌ Error: pyquotex not installed\nRun: pip install pyquotex\n")
    sys.exit(1)

# ═══════════════════════════════════════════════
#  ASYNC LOOP
# ═══════════════════════════════════════════════
ASYNC_LOOP = asyncio.new_event_loop()

def _start_async_loop():
    asyncio.set_event_loop(ASYNC_LOOP)
    ASYNC_LOOP.run_forever()

threading.Thread(target=_start_async_loop, daemon=True, name="AsyncLoop").start()
print("🌀 Async event loop started")

# ═══════════════════════════════════════════════
#  THREAD-SAFE UI QUEUE  (flood-protected)
# ═══════════════════════════════════════════════
UI_QUEUE = Queue()

def _ui_loop():
    while True:
        try:
            payload = UI_QUEUE.get()
            if payload is None:
                break
            eel.updateChart(payload)()
            UI_QUEUE.task_done()
        except Exception as e:
            print(f"[UI Loop]: {e}")

threading.Thread(target=_ui_loop, daemon=True, name="UIUpdater").start()
print("✅ Thread-safe UI queue active")

# ═══════════════════════════════════════════════
#  ASSET MAPS
# ═══════════════════════════════════════════════
ASSET_DISPLAY_MAP = {}
forex_assets = {
    "AUDCAD": "AUD/CAD", "AUDCAD_otc": "AUD/CAD (OTC)", "AUDCHF": "AUD/CHF", "AUDCHF_otc": "AUD/CHF (OTC)",
    "AUDJPY": "AUD/JPY", "AUDJPY_otc": "AUD/JPY (OTC)", "AUDNZD_otc": "AUD/NZD (OTC)", "AUDUSD": "AUD/USD",
    "AUDUSD_otc": "AUD/USD (OTC)", "CADJPY": "CAD/JPY", "CADJPY_otc": "CAD/JPY (OTC)", "CADCHF_otc": "CAD/CHF (OTC)",
    "CHFJPY": "CHF/JPY", "CHFJPY_otc": "CHF/JPY (OTC)", "EURAUD": "EUR/AUD", "EURAUD_otc": "EUR/AUD (OTC)",
    "EURCAD": "EUR/CAD", "EURCAD_otc": "EUR/CAD (OTC)", "EURCHF": "EUR/CHF", "EURCHF_otc": "EUR/CHF (OTC)",
    "EURGBP": "EUR/GBP", "EURGBP_otc": "EUR/GBP (OTC)", "EURJPY": "EUR/JPY", "EURJPY_otc": "EUR/JPY (OTC)",
    "EURNZD_otc": "EUR/NZD (OTC)", "EURSGD_otc": "EUR/SGD (OTC)", "EURUSD": "EUR/USD", "EURUSD_otc": "EUR/USD (OTC)",
    "GBPAUD": "GBP/AUD", "GBPAUD_otc": "GBP/AUD (OTC)", "GBPCAD": "GBP/CAD", "GBPCad_otc": "GBP/CAD (OTC)",
    "GBPCHF": "GBP/CHF", "GBPCHF_otc": "GBP/CHF (OTC)", "GBPJPY": "GBP/JPY", "GBPJPY_otc": "GBP/JPY (OTC)",
    "GBPNZD_otc": "GBP/NZD (OTC)", "GBPUSD": "GBP/USD", "GBPUSD_otc": "GBP/USD (OTC)", "NZDCAD_otc": "NZD/CAD (OTC)",
    "NZDCHF_otc": "NZD/CHF (OTC)", "NZDJPY_otc": "NZD/JPY (OTC)", "NZDUSD_otc": "NZD/USD (OTC)", "USDCAD": "USD/CAD",
    "USDCAD_otc": "USD/CAD (OTC)", "USDCHF": "USD/CHF", "USDCHF_otc": "USD/CHF (OTC)", "USDJPY": "USD/JPY",
    "USDJPY_otc": "USD/JPY (OTC)", "USDARS_otc": "USD/ARS (OTC)", "USDBDT_otc": "USD/BDT (OTC)", "USDCOP_otc": "USD/COP (OTC)",
    "USDDZD_otc": "USD/DZD (OTC)", "USDEGP_otc": "USD/EGP (OTC)", "USDIDR_otc": "USD/IDR (OTC)", "USDINR_otc": "USD/INR (OTC)",
    "USDMXN_otc": "USD/MXN (OTC)", "USDNGN_otc": "USD/NGN (OTC)", "USDPHP_otc": "USD/PHP (OTC)", "USDPKR_otc": "USD/PKR (OTC)",
    "USDTRY_otc": "USD/TRY (OTC)", "USDZAR_otc": "USD/ZAR (OTC)",
}
ASSET_DISPLAY_MAP.update(forex_assets)
crypto_assets = {
    "ADAUSD_otc": "Cardano (OTC)", "APTUSD_otc": "Aptos (OTC)", "ARBUSD_otc": "Arbitrum (OTC)", "ATOUSD_otc": "ATO (OTC)",
    "AVAUSD_otc": "Avalanche (OTC)", "AXSUSD_otc": "Axie Infinity (OTC)", "BCHUSD_otc": "Bitcoin Cash (OTC)",
    "BNBUSD_otc": "Binance Coin (OTC)", "BONUSD_otc": "Bonk (OTC)", "BTCUSD_otc": "Bitcoin (OTC)", "DASUSD_otc": "Dash (OTC)",
    "DOGUSD_otc": "Dogecoin (OTC)", "DOTUSD_otc": "Polkadot (OTC)", "ETCUSD_otc": "Ethereum Classic (OTC)",
    "ETHUSD_otc": "Ethereum (OTC)", "FLOUSD_otc": "Floki (OTC)", "GALUSD_otc": "Gala (OTC)", "HMSUSD_otc": "Hamster Kombat (OTC)",
    "LINUSD_otc": "Chainlink (OTC)", "LTCUSD_otc": "Litecoin (OTC)", "MELUSD_otc": "Melania Meme (OTC)",
    "SHIBUSD_otc": "Shiba Inu (OTC)", "SOLUSD_otc": "Solana (OTC)", "TIAUSD_otc": "Celestia (OTC)", "TONUSD_otc": "Toncoin (OTC)",
    "TRUUSD_otc": "TrueFi (OTC)", "TRXUSD_otc": "TRON (OTC)", "WIFUSD_otc": "Dogwifhat (OTC)", "XRPUSD_otc": "Ripple (OTC)",
    "ZECUSD_otc": "Zcash (OTC)",
}
ASSET_DISPLAY_MAP.update(crypto_assets)
commodities_assets = {
    "XAUUSD": "Gold", "XAUUSD_otc": "Gold (OTC)", "XAGUSD": "Silver", "XAGUSD_otc": "Silver (OTC)",
    "UKBrent_otc": "UK Brent (OTC)", "USCrude_otc": "US Crude (OTC)",
}
ASSET_DISPLAY_MAP.update(commodities_assets)
stocks_assets = {
    "AXP_otc": "American Express (OTC)", "BA_otc": "Boeing Company (OTC)", "FB_otc": "Facebook (OTC)",
    "INTC_otc": "Intel (OTC)", "JNJ_otc": "Johnson & Johnson (OTC)", "MCD_otc": "McDonald's (OTC)",
    "MSFT_otc": "Microsoft (OTC)", "PFE_otc": "Pfizer Inc (OTC)", "PEPUSD_otc": "PepsiCo (OTC)",
}
ASSET_DISPLAY_MAP.update(stocks_assets)
indices_assets = {
    "DJIUSD": "Dow Jones", "NDXUSD": "NASDAQ 100", "F40EUR": "CAC 40", "FTSGBP": "FTSE 100",
    "HSIHKD": "Hong Kong 50", "IBXEUR": "IBEX 35", "JPXJPY": "Nikkei 225", "CHIA50": "China A50",
    "STXEUR": "EURO STOXX 50",
}
ASSET_DISPLAY_MAP.update(indices_assets)

DISPLAY_TO_INTERNAL = {v: k for k, v in ASSET_DISPLAY_MAP.items()}
INTERNAL_TO_DISPLAY = ASSET_DISPLAY_MAP

ASSET_CATEGORIES = {
    "💱 Forex": list(forex_assets.values()),
    "₿ Crypto": list(crypto_assets.values()),
    "🛢️ Commodities": list(commodities_assets.values()),
    "🏦 Stocks": list(stocks_assets.values()),
    "📊 Indices": list(indices_assets.values()),
}

TIMEFRAMES = {
    "5s": 5, "10s": 10, "15s": 15, "30s": 30,
    "1m": 60, "2m": 120, "3m": 180, "5m": 300,
    "10m": 600, "15m": 900, "30m": 1800,
    "1h": 3600, "4h": 14400
}

# ═══════════════════════════════════════════════
#  GLOBAL STATE
# ═══════════════════════════════════════════════
CLIENT           = None
CURRENT_ASSET    = "AUD/CAD (OTC)"
CURRENT_TIMEFRAME = "1m"
CANDLES          = {}
CURRENT_CANDLE   = {}
SERVER_TIME_OFFSET = 0
LAST_TICK_TIME   = time.time()
WATCHED_ASSETS   = set()

# Volume footprint: raw (price, direction) ticks for the CURRENTLY FORMING candle of
# each (asset, frame). Reset every time that candle closes -- committed candles only
# keep the small summarized row list (see FOOTPRINT_SETTINGS / _build_footprint),
# not the raw ticks, so memory stays bounded.
CURRENT_FOOTPRINT_TICKS = {}   # asset -> frame -> [(price, direction), ...]
LAST_TICK_PRICE = {}           # asset -> last traded price, used to classify tick direction
LAST_TICK_DIRECTION = {}       # asset -> last classified direction (1=buy, -1=sell), for ties

FOOTPRINT_SETTINGS = {
    "enabled": False,
    "rows": 10,             # price rows the candle's range is divided into
    "min_bar_width": 30,    # don't draw footprint on candles narrower than this (px)
    "buy_color": "#00c853",
    "sell_color": "#ff3b30",
}

# Bumped on every change_asset() call. start_streaming() captures the value it was
# launched with and bails out (without touching shared state or pushing to the UI)
# if a newer switch has already started by the time it finishes — this prevents
# two overlapping pair switches from racing and the older one silently winning.
ASSET_SWITCH_GEN = 0
ASSET_SWITCH_LOCK = threading.Lock()

CANDLE_COLORS = {
    "upColor":        "#7ea816",
    "downColor":      "#e0312b",
    "borderUpColor":  "#7ea816",
    "borderDownColor":"#e0312b",
    "wickUpColor":    "#7ea816",
    "wickDownColor":  "#e0312b",
}

# ═══════════════════════════════════════════════
#  WALLPAPER  (persisted chart background image)
# ═══════════════════════════════════════════════
WALLPAPER_DIR  = "web/wallpaper"
WALLPAPER_META = os.path.join(WALLPAPER_DIR, "meta.json")
WALLPAPER_SETTINGS = {
    "enabled":  False,
    "filename": "",      # e.g. "wallpaper.png" inside WALLPAPER_DIR, served as a static file
    "opacity":  0.35,
    "blur":     0,
    "fit":      "cover", # cover | contain | stretch | tile
    "zoom":     1.0,      # 1.0 = 100%, range 0.5–4.0
    "pan_x":    0,        # pan offset in % of layer width, -50..50
    "pan_y":    0,        # pan offset in % of layer height, -50..50
}

def _load_wallpaper_meta():
    global WALLPAPER_SETTINGS
    try:
        if os.path.exists(WALLPAPER_META):
            import json
            with open(WALLPAPER_META, "r", encoding="utf-8") as f:
                data = json.load(f)
            WALLPAPER_SETTINGS.update(data)
    except Exception as e:
        print(f"⚠️ wallpaper meta load error: {e}")

def _save_wallpaper_meta():
    try:
        import json
        os.makedirs(WALLPAPER_DIR, exist_ok=True)
        with open(WALLPAPER_META, "w", encoding="utf-8") as f:
            json.dump(WALLPAPER_SETTINGS, f)
    except Exception as e:
        print(f"⚠️ wallpaper meta save error: {e}")

# ═══════════════════════════════════════════════
#  LIQUIDITY SWEEP SETTINGS
# ═══════════════════════════════════════════════
LIQUIDITY_SETTINGS = {
    "enabled": False,
    "swing_len": 10,
    "zone_pad": 0.5,
    "max_zones": 8,
    "zone_expiry": 300,
    "min_dist": 1.5,
    "sweep_bars": 3,
    "filt_vol": False,
    "vol_mult": 1.0,
    "filt_wick": True,
    "bull_color":   "#003cb4",
    "bear_color":   "#c82828",
    "signal_color": "#ff8c00",
}

# ═══════════════════════════════════════════════
#  SMC 3D ORDER BLOCK SETTINGS
# ═══════════════════════════════════════════════
SMC_SETTINGS = {
    "enabled": False,
    "swing_len": 5,
    "ob_mode": "length",        # "length" | "full"
    "ob_last": 5,
    "mitigation": "close",      # "close" | "wick" | "avg"
    "show_breakers": False,
    "overlap_filter": True,
    "fvg_enabled": False,
    "fvg_last": 5,
    "fvg_threshold": 0.0,
    "fvg_mitigation": "close",
    "fvg_breakers": False,
    "ob3d_enabled": True,
    "ob3d_depth": 8,
    "ob3d_angle": 70,
    "bull_color": "#089981",
    "bear_color": "#f23645",
    "fvg_bull_color": "#089981",
    "fvg_bear_color": "#f23645",
}

# ═══════════════════════════════════════════════
#  X-RAY VISION SETTINGS  (per-candle buy/sell strength, trend, big-player zones)
# ═══════════════════════════════════════════════
XRAY_SETTINGS = {
    "enabled": True,
    "trend_period": 14,     # bars averaged into the trend-strength score
    "big_player_mult": 1.8, # volume >= avg_volume * this => flagged as a big-player / high-demand zone
    "buy_color":  "#00c853",
    "sell_color": "#ff3b30",
    "zone_color": "#ffd700",
}

# ═══════════════════════════════════════════════
#  LIQUIDITY SWEEP ENGINE  (Pine Script v6 port) - OPTIMIZED
# ═══════════════════════════════════════════════
class LiquiditySweepEngine:
    """
    Port of the Pine Script "Liquidity Sweep" indicator.
    Detects sweep zones and reversal signals.
    OPTIMIZED: Incremental updates for performance.
    """
    def __init__(self, opts=None):
        if opts is None:
            opts = {}
        
        # --- Inputs: Zones ---
        self.swing_len = opts.get('swingLen', 10)
        self.zone_pad = opts.get('zonePad', 0.5)
        self.max_zones = opts.get('maxZones', 8)
        self.zone_expiry = opts.get('zoneExpiry', 300)
        self.min_dist = opts.get('minDist', 1.5)
        
        # --- Inputs: Confirmation ---
        self.sweep_bars = opts.get('sweepBars', 3)
        self.filt_vol = opts.get('filtVol', False)
        self.vol_mult = opts.get('volMult', 1.0)
        self.filt_wick = opts.get('filtWick', True)
        
        # --- State ---
        self.zones = []
        self.total_bull_sweeps = 0
        self.total_bear_sweeps = 0
        self.cnt_bull = 0
        self.cnt_bear = 0
        self._last_processed_index = -1
        self._zone_id_seq = 0
        
        # Signals for rendering
        self.signals = []
        
        # Cache for performance
        self._cached_candles = []
        
    def reset(self):
        self.zones = []
        self.total_bull_sweeps = 0
        self.total_bear_sweeps = 0
        self.cnt_bull = 0
        self.cnt_bear = 0
        self._last_processed_index = -1
        self._zone_id_seq = 0
        self.signals = []
        self._cached_candles = []
        
    @staticmethod
    def _atr(candles, i, period=14):
        if i < 1:
            return float('nan')
        start = max(1, i - period + 1)
        total = 0
        count = 0
        for k in range(start, i + 1):
            if k < 1:
                continue
            tr = max(
                candles[k]['high'] - candles[k]['low'],
                abs(candles[k]['high'] - candles[k-1]['close']),
                abs(candles[k]['low'] - candles[k-1]['close'])
            )
            total += tr
            count += 1
        return total / count if count > 0 else float('nan')
    
    @staticmethod
    def _sma(candles, i, period, field='close'):
        start = max(0, i - period + 1)
        if i - start + 1 < period:
            return float('nan')
        total = 0
        for k in range(start, i + 1):
            val = candles[k].get(field, 0)
            total += val
        return total / period
    
    @staticmethod
    def _is_pivot_high(candles, i, length):
        if i < length or i + length >= len(candles):
            return False
        v = candles[i]['high']
        for k in range(i - length, i + length + 1):
            if k == i:
                continue
            if candles[k]['high'] >= v:
                return False
        return True
    
    @staticmethod
    def _is_pivot_low(candles, i, length):
        if i < length or i + length >= len(candles):
            return False
        v = candles[i]['low']
        for k in range(i - length, i + length + 1):
            if k == i:
                continue
            if candles[k]['low'] <= v:
                return False
        return True
    
    def _too_close(self, level, is_bull, atr_val):
        for z in self.zones:
            if z.get('active', False) and z.get('isBull') == is_bull:
                mid = (z['top'] + z['bot']) / 2
                if abs(level - mid) < atr_val * self.min_dist:
                    return True
        return False
    
    def _create_zone(self, top, bot, start_bar, is_bull):
        z = {
            'id': self._zone_id_seq,
            'top': top,
            'bot': bot,
            'startBar': start_bar,
            'isBull': is_bull,
            'active': True,
            'swept': False,
            'sweepBar': 0,
            'touchBull': 0,
            'touchBear': 0,
            'rightEdge': start_bar + 50,
            'state': None,
        }
        self._zone_id_seq += 1
        self.zones.append(z)
        
        while len(self.zones) > self.max_zones * 2:
            self.zones.pop(0)
    
    def process_bar(self, candles, i, is_confirmed):
        """Process a single bar - optimized for incremental updates"""
        # Need enough bars for pivot detection
        if len(candles) < self.swing_len * 2 + 1:
            return
        
        # Need at least swing_len bars on each side for pivot detection
        if i < self.swing_len or i + self.swing_len >= len(candles):
            return
        
        # Only process confirmed bars (historical) or allow repaint
        if not is_confirmed and i == len(candles) - 1:
            # For live bar, only check sweeps, don't create new zones
            self._check_sweeps(candles, i)
            return
        
        if not is_confirmed:
            return
        
        atr_val = self._atr(candles, i, 14)
        if not atr_val or atr_val != atr_val or atr_val == 0:
            return
        
        is_pivot_high = self._is_pivot_high(candles, i, self.swing_len)
        is_pivot_low = self._is_pivot_low(candles, i, self.swing_len)
        
        bar = candles[i]
        
        # Get volume safely
        volume = bar.get('volume', 0)
        vol_sma = self._sma(candles, i, 20, 'volume')
        if vol_sma != vol_sma or vol_sma == 0:
            vol_sma = max(volume, 1)
        
        # --- Zone creation ---
        if is_pivot_low:
            if not self._too_close(bar['low'], True, atr_val):
                z_top = bar['low']
                z_bot = bar['low'] - atr_val * self.zone_pad
                self._create_zone(z_top, z_bot, i, True)
        
        if is_pivot_high:
            if not self._too_close(bar['high'], False, atr_val):
                z_top = bar['high'] + atr_val * self.zone_pad
                z_bot = bar['high']
                self._create_zone(z_top, z_bot, i, False)
        
        # --- Check sweeps ---
        self._check_sweeps(candles, i)
    
    def _check_sweeps(self, candles, i):
        """Check sweep conditions on a bar - extracted for performance"""
        if i < 0 or i >= len(candles):
            return
        
        bar = candles[i]
        volume = bar.get('volume', 0)
        vol_sma = self._sma(candles, i, 20, 'volume')
        if vol_sma != vol_sma or vol_sma == 0:
            vol_sma = max(volume, 1)
        
        sig_bull = False
        sig_bear = False
        
        for idx in range(len(self.zones) - 1, -1, -1):
            z = self.zones[idx]
            if not z.get('active', False):
                continue
            
            if i - z['startBar'] > self.zone_expiry:
                z['active'] = False
                continue
            
            z['rightEdge'] = i + 20
            
            if z['isBull']:
                if bar['low'] <= z['top'] and not z.get('swept', False):
                    z['swept'] = True
                    z['sweepBar'] = i
                    z['state'] = 'activated'
                
                if (z.get('swept', False) and z.get('state') != 'confirmed'
                        and (i - z['sweepBar']) <= self.sweep_bars):
                    bull_candle = bar['close'] > bar['open']
                    closed_above = bar['close'] > z['top']
                    vol_ok = True
                    if self.filt_vol and volume > 0 and vol_sma > 0:
                        vol_ok = volume > vol_sma * self.vol_mult
                    wick_ok = not self.filt_wick or (bar['close'] - bar['low']) > (bar['high'] - bar['low']) * 0.5
                    
                    if bull_candle and closed_above and vol_ok and wick_ok:
                        sig_bull = True
                        z['touchBull'] += 1
                        self.total_bull_sweeps += 1
                        z['state'] = 'confirmed'
                        self.signals.append({
                            'index': i,
                            'direction': 'bullish',
                            'price': bar['close'],
                            'time': bar['time']
                        })
                        break
                
                if z.get('swept', False) and (i - z['sweepBar']) > self.sweep_bars:
                    z['touchBear'] += 1
                    z['swept'] = False
                    z['state'] = None
            
            else:
                if bar['high'] >= z['bot'] and not z.get('swept', False):
                    z['swept'] = True
                    z['sweepBar'] = i
                    z['state'] = 'activated'
                
                if (z.get('swept', False) and z.get('state') != 'confirmed'
                        and (i - z['sweepBar']) <= self.sweep_bars):
                    bear_candle = bar['close'] < bar['open']
                    closed_below = bar['close'] < z['bot']
                    vol_ok = True
                    if self.filt_vol and volume > 0 and vol_sma > 0:
                        vol_ok = volume > vol_sma * self.vol_mult
                    wick_ok = not self.filt_wick or (bar['high'] - bar['close']) > (bar['high'] - bar['low']) * 0.5
                    
                    if bear_candle and closed_below and vol_ok and wick_ok:
                        sig_bear = True
                        z['touchBear'] += 1
                        self.total_bear_sweeps += 1
                        z['state'] = 'confirmed'
                        self.signals.append({
                            'index': i,
                            'direction': 'bearish',
                            'price': bar['close'],
                            'time': bar['time']
                        })
                        break
                
                if z.get('swept', False) and (i - z['sweepBar']) > self.sweep_bars:
                    z['touchBull'] += 1
                    z['swept'] = False
                    z['state'] = None
        
        if sig_bull:
            self.cnt_bull += 1
        if sig_bear:
            self.cnt_bear += 1
    
    def update(self, candles, allow_repaint=False):
        """Update with new candles - incremental processing"""
        if not candles or len(candles) < self.swing_len * 2 + 1:
            return
        
        # If we have cached candles, check if they match
        if self._cached_candles and len(self._cached_candles) == len(candles):
            # Check if the last candle changed (live update)
            if self._cached_candles[-1]['time'] == candles[-1]['time']:
                # Same candle, just update sweep check on last bar
                last_idx = len(candles) - 1
                self._check_sweeps(candles, last_idx)
                self._cached_candles = candles.copy()
                return
        
        # New bars added or full reset
        if self._last_processed_index == -1 or len(candles) > len(self._cached_candles):
            start_from = max(self._last_processed_index + 1, 0)
        else:
            start_from = self._last_processed_index + 1
        
        last_index = len(candles) - 1
        
        # Process new bars (all except last, which is live)
        for i in range(start_from, last_index):
            is_confirmed = True
            self.process_bar(candles, i, is_confirmed)
        
        # Process the last bar (live) - check sweeps only
        if last_index >= 0:
            self._check_sweeps(candles, last_index)
        
        # Same fix as SMCEngine.update(): last_index is the still-forming bar and was
        # never run through process_bar(..., is_confirmed=True) above, so it must not
        # be marked as processed yet — otherwise it gets permanently skipped once it
        # closes and the array grows by one.
        self._last_processed_index = last_index - 1
        self._cached_candles = candles.copy()
    
    def get_zones(self):
        return [z for z in self.zones if z.get('active', False)]
    
    def get_signals(self):
        return self.signals
    
    def get_stats(self):
        return {
            'bull_sweeps': self.cnt_bull,
            'bear_sweeps': self.cnt_bear,
            'active_zones': len([z for z in self.zones if z.get('active', False)]),
            'total_bull': self.total_bull_sweeps,
            'total_bear': self.total_bear_sweeps,
        }


SWEEP_ENGINE = LiquiditySweepEngine()

# ═══════════════════════════════════════════════
#  SMC 3D ORDER BLOCK ENGINE  (clean SMC re-implementation)
# ═══════════════════════════════════════════════
class SMCEngine:
    """
    Smart-Money-Concepts engine: market structure (BOS/CHoCH), volumetric
    order blocks, and fair value gaps. This is a clean re-implementation of
    the SMC concepts the source Pine script is built on, not a line-by-line
    port of its internal state machine.
    """
    def __init__(self, opts=None):
        opts = opts or {}
        self.swing_len      = opts.get('swing_len', 5)
        self.ob_mode        = opts.get('ob_mode', 'length')   # 'length' | 'full'
        self.ob_last        = opts.get('ob_last', 5)
        self.mitigation     = opts.get('mitigation', 'close')  # close|wick|avg
        self.show_breakers  = opts.get('show_breakers', False)
        self.overlap_filter = opts.get('overlap_filter', True)

        self.fvg_enabled    = opts.get('fvg_enabled', False)
        self.fvg_last       = opts.get('fvg_last', 5)
        self.fvg_threshold  = opts.get('fvg_threshold', 0.0)
        self.fvg_mitigation = opts.get('fvg_mitigation', 'close')
        self.fvg_breakers   = opts.get('fvg_breakers', False)

        self.reset()

    def reset(self):
        self.trend = 0
        self.swing_high = None
        self.swing_low = None
        self.swing_high_idx = None
        self.swing_low_idx = None
        self.bull_obs = []
        self.bear_obs = []
        self.bull_fvgs = []
        self.bear_fvgs = []
        self._ob_seq = 0
        self._fvg_seq = 0
        self._last_processed_index = -1
        self._cached_len = 0

    # ---- helpers -------------------------------------------------
    @staticmethod
    def _atr(candles, i, period=200):
        if i < 1:
            return float('nan')
        start = max(1, i - period + 1)
        total = 0.0
        count = 0
        for k in range(start, i + 1):
            tr = max(
                candles[k]['high'] - candles[k]['low'],
                abs(candles[k]['high'] - candles[k - 1]['close']),
                abs(candles[k]['low'] - candles[k - 1]['close']),
            )
            total += tr
            count += 1
        return total / count if count else float('nan')

    @staticmethod
    def _is_pivot_high(candles, i, length):
        if i < length or i + length >= len(candles):
            return False
        v = candles[i]['high']
        for k in range(i - length, i + length + 1):
            if k != i and candles[k]['high'] >= v:
                return False
        return True

    @staticmethod
    def _is_pivot_low(candles, i, length):
        if i < length or i + length >= len(candles):
            return False
        v = candles[i]['low']
        for k in range(i - length, i + length + 1):
            if k != i and candles[k]['low'] <= v:
                return False
        return True

    @staticmethod
    def _last_bear_candle(candles, lo, hi):
        lo = max(lo, 0)
        for k in range(hi, lo - 1, -1):
            if candles[k]['close'] < candles[k]['open']:
                return k
        return hi

    @staticmethod
    def _last_bull_candle(candles, lo, hi):
        lo = max(lo, 0)
        for k in range(hi, lo - 1, -1):
            if candles[k]['close'] > candles[k]['open']:
                return k
        return hi

    def _make_ob(self, candles, idx, bull, atr_val):
        c = candles[idx]
        if self.ob_mode == 'full':
            top, btm = c['high'], c['low']
        else:
            depth = atr_val if atr_val == atr_val else (c['high'] - c['low'])
            if bull:
                top = c['high']
                btm = max(c['low'], top - depth)
            else:
                btm = c['low']
                top = min(c['high'], btm + depth)
        ob = {
            'id': self._ob_seq, 'bull': bull, 'top': top, 'btm': btm,
            'avg': (top + btm) / 2.0, 'loc': idx, 'vol': c.get('volume', 0),
            'mitigated': False, 'mitLoc': None, 'rightIdx': idx,
            'buyCount': 0, 'sellCount': 0,
        }
        self._ob_seq += 1
        return ob

    def _track_pressure(self, ob_list, bar, i):
        """Tally bullish vs bearish closes on every bar since an order block
        formed, while it's still active. This is the buy/sell pressure ratio
        shown on the chart -- not a volume share."""
        for ob in ob_list:
            if ob['mitigated'] or i <= ob['loc']:
                continue
            if bar['close'] > bar['open']:
                ob['buyCount'] += 1
            elif bar['close'] < bar['open']:
                ob['sellCount'] += 1

    def _mitigate(self, ob_list, bar, i):
        for ob in ob_list:
            if ob['mitigated']:
                continue
            if ob['bull']:
                if self.mitigation == 'close':
                    broke = min(bar['close'], bar['open']) < ob['btm']
                elif self.mitigation == 'wick':
                    broke = bar['low'] < ob['btm']
                else:
                    broke = bar['low'] < ob['avg']
            else:
                if self.mitigation == 'close':
                    broke = max(bar['close'], bar['open']) > ob['top']
                elif self.mitigation == 'wick':
                    broke = bar['high'] > ob['top']
                else:
                    broke = bar['high'] > ob['avg']
            if broke:
                ob['mitigated'] = True
                ob['mitLoc'] = i
            else:
                ob['rightIdx'] = i
        if not self.show_breakers:
            ob_list[:] = [o for o in ob_list if not o['mitigated']]

    def _remove_overlaps(self, items):
        items = sorted(items, key=lambda o: o['loc'], reverse=True)
        kept = []
        for o in items:
            overlap = False
            for k in kept:
                if o['top'] >= k['btm'] and o['btm'] <= k['top']:
                    overlap = True
                    break
            if not overlap:
                kept.append(o)
        return kept

    # ---- FVG -------------------------------------------------------
    def _try_make_fvg(self, candles, i, atr_val):
        if i < 2:
            return
        h2, l2 = candles[i - 2]['high'], candles[i - 2]['low']
        h, l = candles[i]['high'], candles[i]['low']
        thresh = atr_val * self.fvg_threshold if atr_val == atr_val else 0
        if l > h2 and (l - h2) > thresh:
            self.bull_fvgs.insert(0, {
                'id': self._fvg_seq, 'bull': True, 'top': l, 'btm': h2,
                'loc': i - 1, 'mitigated': False, 'mitLoc': None, 'rightIdx': i,
            })
            self._fvg_seq += 1
        if h < l2 and (l2 - h) > thresh:
            self.bear_fvgs.insert(0, {
                'id': self._fvg_seq, 'bull': False, 'top': l2, 'btm': h,
                'loc': i - 1, 'mitigated': False, 'mitLoc': None, 'rightIdx': i,
            })
            self._fvg_seq += 1

    def _mitigate_fvg(self, fvg_list, bar, i):
        for fvg in fvg_list:
            if fvg['mitigated']:
                continue
            if fvg['bull']:
                if self.fvg_mitigation == 'close':
                    broke = min(bar['close'], bar['open']) < fvg['btm']
                elif self.fvg_mitigation == 'wick':
                    broke = bar['low'] < fvg['btm']
                else:
                    broke = bar['low'] < (fvg['top'] + fvg['btm']) / 2.0
            else:
                if self.fvg_mitigation == 'close':
                    broke = max(bar['close'], bar['open']) > fvg['top']
                elif self.fvg_mitigation == 'wick':
                    broke = bar['high'] > fvg['top']
                else:
                    broke = bar['high'] > (fvg['top'] + fvg['btm']) / 2.0
            if broke:
                fvg['mitigated'] = True
                fvg['mitLoc'] = i
            else:
                fvg['rightIdx'] = i
        if not self.fvg_breakers:
            fvg_list[:] = [f for f in fvg_list if not f['mitigated']]

    # ---- main loop --------------------------------------------------
    def process_bar(self, candles, i, is_confirmed):
        if not is_confirmed:
            return
        if i < self.swing_len * 2 + 1:
            return

        bar = candles[i]
        atr_val = self._atr(candles, i, 200)

        if self.swing_high is None:
            self.swing_high = bar['high']
            self.swing_high_idx = i
        if self.swing_low is None:
            self.swing_low = bar['low']
            self.swing_low_idx = i

        pivot_idx = i - self.swing_len
        if pivot_idx >= 0:
            if self._is_pivot_high(candles, pivot_idx, self.swing_len):
                if self.trend != 1 or self.swing_high_idx is None or candles[pivot_idx]['high'] > self.swing_high:
                    self.swing_high = candles[pivot_idx]['high']
                    self.swing_high_idx = pivot_idx
            if self._is_pivot_low(candles, pivot_idx, self.swing_len):
                if self.trend != -1 or self.swing_low_idx is None or candles[pivot_idx]['low'] < self.swing_low:
                    self.swing_low = candles[pivot_idx]['low']
                    self.swing_low_idx = pivot_idx

        if self.swing_high is not None and bar['close'] > self.swing_high:
            lo = self.swing_low_idx if self.swing_low_idx is not None else 0
            origin = self._last_bear_candle(candles, lo, i - 1)
            ob = self._make_ob(candles, origin, True, atr_val)
            self.bull_obs.insert(0, ob)
            self.bull_obs = self.bull_obs[: max(self.ob_last * 4, 12)]
            self.trend = 1
            self.swing_high = bar['high']
            self.swing_high_idx = i

        if self.swing_low is not None and bar['close'] < self.swing_low:
            hi = self.swing_high_idx if self.swing_high_idx is not None else 0
            origin = self._last_bull_candle(candles, hi, i - 1)
            ob = self._make_ob(candles, origin, False, atr_val)
            self.bear_obs.insert(0, ob)
            self.bear_obs = self.bear_obs[: max(self.ob_last * 4, 12)]
            self.trend = -1
            self.swing_low = bar['low']
            self.swing_low_idx = i

        self._track_pressure(self.bull_obs, bar, i)
        self._track_pressure(self.bear_obs, bar, i)
        self._mitigate(self.bull_obs, bar, i)
        self._mitigate(self.bear_obs, bar, i)
        if self.overlap_filter:
            self.bull_obs = self._remove_overlaps(self.bull_obs)
            self.bear_obs = self._remove_overlaps(self.bear_obs)

        if self.fvg_enabled:
            self._try_make_fvg(candles, i, atr_val)
            self._mitigate_fvg(self.bull_fvgs, bar, i)
            self._mitigate_fvg(self.bear_fvgs, bar, i)
            if self.overlap_filter:
                self.bull_fvgs = self._remove_overlaps(self.bull_fvgs)
                self.bear_fvgs = self._remove_overlaps(self.bear_fvgs)

    def update(self, candles):
        n = len(candles)
        if n < self.swing_len * 2 + 2:
            return
        last_index = n - 1
        start_from = max(self._last_processed_index + 1, 0)
        if n < self._cached_len:
            start_from = 0
            self.reset()
        for i in range(start_from, last_index):
            self.process_bar(candles, i, True)
        # NOTE: only bars up to (last_index - 1) were actually looped over above —
        # last_index itself is the still-forming candle and is intentionally skipped.
        # Marking last_index as "processed" here was the bug: once that candle closes
        # and a new one is appended, start_from would already equal the new last_index,
        # so the freshly-closed candle would be silently skipped forever and the FVG/OB
        # engine would stop advancing past the initial history load.
        self._last_processed_index = last_index - 1
        self._cached_len = n

    def _with_pressure(self, obs):
        shown = obs[: self.ob_last]
        out = []
        for o in shown:
            d = dict(o)
            total = o['buyCount'] + o['sellCount']
            if total == 0:
                d['buyPct'] = 50.0
                d['sellPct'] = 50.0
            else:
                d['buyPct'] = round((o['buyCount'] / total) * 100, 1)
                d['sellPct'] = round(100 - d['buyPct'], 1)
            out.append(d)
        return out

    def get_order_blocks(self):
        return {
            'bull': self._with_pressure(self.bull_obs),
            'bear': self._with_pressure(self.bear_obs),
        }

    def get_fvgs(self):
        return {
            'bull': self.bull_fvgs[: self.fvg_last],
            'bear': self.bear_fvgs[: self.fvg_last],
        }

    def get_stats(self):
        return {
            'bull_obs': len([o for o in self.bull_obs if not o['mitigated']]),
            'bear_obs': len([o for o in self.bear_obs if not o['mitigated']]),
            'trend': self.trend,
        }
SMC_ENGINE = SMCEngine(SMC_SETTINGS)

# ═══════════════════════════════════════════════
#  X-RAY VISION ENGINE
#  Per-candle buyer/seller strength (no real order-book on Quotex, so this is
#  a defensible price-action proxy -- Elder-style "buying pressure" ratio: how
#  much of the bar's true range closed on the buyer's side vs the seller's
#  side), a rolling trend-strength score, and "big player" / high-demand
#  zones flagged wherever traded volume spikes well above its recent average.
# ═══════════════════════════════════════════════
class XRayEngine:
    def __init__(self, opts=None):
        opts = opts or {}
        self.trend_period    = opts.get('trend_period', 14)
        self.big_player_mult = opts.get('big_player_mult', 1.8)

    @staticmethod
    def _bar_pressure(candles, i):
        """buyPct/sellPct for one bar: what fraction of the bar's true range
        (vs the prior close) closed toward the high (buyers) vs the low (sellers)."""
        c = candles[i]
        prev_close = candles[i - 1]['close'] if i > 0 else c['open']
        hi = max(c['high'], prev_close)
        lo = min(c['low'], prev_close)
        rng = hi - lo
        if rng <= 0:
            return 50.0, 50.0
        buy_pct = max(0.0, min(100.0, ((c['close'] - lo) / rng) * 100.0))
        return round(buy_pct, 1), round(100.0 - buy_pct, 1)

    def compute(self, candles):
        n = len(candles)
        if n == 0:
            return {"per_candle": [], "trend": {"score": 0, "label": "Neutral"}, "zones": []}

        per_candle = []
        for i in range(n):
            buy_pct, sell_pct = self._bar_pressure(candles, i)
            per_candle.append({"buyPct": buy_pct, "sellPct": sell_pct})

        # Trend strength: average buy-pressure deviation from 50/50 over the last
        # `trend_period` bars, scaled to a -100..100 score.
        period = max(1, min(self.trend_period, n))
        recent = per_candle[-period:]
        avg_delta = sum(p["buyPct"] - 50.0 for p in recent) / period
        score = max(-100, min(100, round(avg_delta * 2, 1)))
        if score >= 60:
            label = "Strong Bullish"
        elif score >= 20:
            label = "Bullish"
        elif score > -20:
            label = "Neutral"
        elif score > -60:
            label = "Bearish"
        else:
            label = "Strong Bearish"

        # Big-player / high-demand zones: bars whose volume spikes well above
        # the recent average -- a proxy for large-lot / institutional activity.
        lookback = candles[-150:]
        start_idx = n - len(lookback)
        vols = [c.get('volume', 0) for c in lookback if c.get('volume', 0) > 0]
        zones = []
        if vols:
            avg_vol = sum(vols) / len(vols)
            if avg_vol > 0:
                for j, c in enumerate(lookback):
                    v = c.get('volume', 0)
                    if v >= avg_vol * self.big_player_mult:
                        idx = start_idx + j
                        zones.append({
                            "loc": idx, "time": c['time'],
                            "top": c['high'], "btm": c['low'],
                            "vol": v, "volRatio": round(v / avg_vol, 2),
                            "bull": c['close'] >= c['open'],
                        })
        return {
            "per_candle": per_candle,
            "trend": {"score": score, "label": label},
            "zones": zones[-25:],
        }
XRAY_ENGINE = XRayEngine(XRAY_SETTINGS)

# ═══════════════════════════════════════════════
#  BACKGROUND TASKS
# ═══════════════════════════════════════════════
async def realtime_heartbeat():
    global CLIENT, CURRENT_ASSET
    while True:
        await asyncio.sleep(45)
        try:
            if CLIENT and CURRENT_ASSET:
                internal = DISPLAY_TO_INTERNAL.get(CURRENT_ASSET)
                if internal:
                    await CLIENT.start_realtime_price(internal, 1)
                    print("💓 Heartbeat sent")
        except Exception as e:
            print(f"⚠️ Heartbeat error: {e}")

async def market_activity_ping():
    global CLIENT, CURRENT_ASSET, CURRENT_TIMEFRAME
    while True:
        await asyncio.sleep(180)
        try:
            if CLIENT and CURRENT_ASSET:
                internal = DISPLAY_TO_INTERNAL.get(CURRENT_ASSET, "AUDCAD_otc")
                period   = TIMEFRAMES.get(CURRENT_TIMEFRAME, 60)
                await CLIENT.get_candles(asset=internal, end_from_time=time.time(),
                                         offset=period * 2, period=period)
                print("📡 Market ping sent")
        except Exception as e:
            print(f"⚠️ Market ping failed: {str(e)[:80]}")

def price_sleep_watcher():
    global LAST_TICK_TIME, CLIENT, CURRENT_ASSET
    while True:
        time.sleep(20)
        diff = time.time() - LAST_TICK_TIME
        if diff > 60:
            print(f"♻️ Stream idle {int(diff)}s — restarting…")
            try:
                if CLIENT and CURRENT_ASSET:
                    internal = DISPLAY_TO_INTERNAL.get(CURRENT_ASSET)
                    if internal:
                        future = asyncio.run_coroutine_threadsafe(
                            CLIENT.start_realtime_price(internal, 1), ASYNC_LOOP)
                        future.result(timeout=5)
                        LAST_TICK_TIME = time.time()
                        print("✅ Stream restarted")
            except Exception as e:
                print(f"❌ Restart failed: {e}")

threading.Thread(target=price_sleep_watcher, daemon=True, name="PriceWatcher").start()
print("✅ Price watcher started (auto-restart)")

# ═══════════════════════════════════════════════
#  CANDLE HELPERS
# ═══════════════════════════════════════════════
def safe_stop_realtime_price(asset):
    global CLIENT
    if CLIENT and hasattr(CLIENT, 'stop_realtime_price'):
        try:
            asyncio.run_coroutine_threadsafe(CLIENT.stop_realtime_price(asset), ASYNC_LOOP).result(timeout=5)
        except Exception as e:
            print(f"⚠️ stop_realtime_price: {e}")

def _build_footprint_rows(low, high, ticks, rows):
    """Bucket raw (price, direction) ticks into `rows` price levels spanning
    [low, high], tallying buy vs sell tick counts per level (tick-count is the
    volume proxy here, same convention already used elsewhere in this file --
    there's no real per-price trade size on Quotex). Returns rows sorted
    high-price-first, empty levels omitted."""
    if not ticks:
        return []
    if high <= low:
        buy = sum(1 for _, d in ticks if d > 0)
        sell = len(ticks) - buy
        return [{"price": low, "buy": buy, "sell": sell}]
    step = (high - low) / rows
    buy_counts  = [0] * rows
    sell_counts = [0] * rows
    for price, direction in ticks:
        idx = int((price - low) / step)
        if idx < 0: idx = 0
        if idx >= rows: idx = rows - 1
        if direction > 0: buy_counts[idx] += 1
        else: sell_counts[idx] += 1
    out = []
    for i in range(rows - 1, -1, -1):
        b, s = buy_counts[i], sell_counts[i]
        if b + s == 0:
            continue
        out.append({"price": round(low + step * (i + 0.5), 6), "buy": b, "sell": s})
    return out

def update_candle(asset, frame, price, ts_sec, direction=1):
    global CANDLES, CURRENT_CANDLE, CURRENT_FOOTPRINT_TICKS
    duration    = TIMEFRAMES[frame]
    candle_start = (ts_sec // duration) * duration
    curr = CURRENT_CANDLE.get(asset, {}).get(frame, {})
    fp_ticks = CURRENT_FOOTPRINT_TICKS.setdefault(asset, {}).setdefault(frame, [])
    if not curr or curr.get("time") != candle_start:
        if curr:
            if FOOTPRINT_SETTINGS.get("enabled", False):
                curr["footprint"] = _build_footprint_rows(
                    curr["low"], curr["high"], fp_ticks, FOOTPRINT_SETTINGS.get("rows", 10))
            CANDLES.setdefault(asset, {}).setdefault(frame, []).append(curr.copy())
            if len(CANDLES[asset][frame]) > 500:
                CANDLES[asset][frame] = CANDLES[asset][frame][-500:]
        CURRENT_CANDLE.setdefault(asset, {})[frame] = {
            "time": candle_start, "open": price, "high": price, "low": price, "close": price}
        CURRENT_FOOTPRINT_TICKS[asset][frame] = [(price, direction)]
    else:
        if price > curr["high"]: curr["high"] = price
        if price < curr["low"]:  curr["low"]  = price
        curr["close"] = price
        fp_ticks.append((price, direction))

def process_message(message):
    global CANDLES, CURRENT_CANDLE, CURRENT_ASSET, SERVER_TIME_OFFSET, LAST_TICK_TIME, SWEEP_ENGINE, LAST_TICK_PRICE, LAST_TICK_DIRECTION
    LAST_TICK_TIME = time.time()
    if CURRENT_ASSET is None:
        return
    try:
        text  = message.decode('utf-8', errors='ignore') if isinstance(message, bytes) else str(message)
        match = re.search(r'\[\[("([^"]+)"|([^,\]]+)),\s*([\d.]+),\s*([\d.]+),\s*\d+\]\]', text)
        if not match:
            return
        asset_raw    = (match.group(2) or match.group(3) or '').strip()
        if asset_raw not in ASSET_DISPLAY_MAP:
            return
        asset_display = ASSET_DISPLAY_MAP[asset_raw]
        timestamp     = float(match.group(4))
        price         = float(match.group(5))
        ts_sec        = int(timestamp)
        SERVER_TIME_OFFSET = timestamp - time.time()

        # Tick-rule direction (uptick=buyer aggressor, downtick=seller aggressor),
        # used by the volume footprint. Ties repeat the last known direction.
        prev_price = LAST_TICK_PRICE.get(asset_display)
        if prev_price is None or price > prev_price:
            direction = 1
        elif price < prev_price:
            direction = -1
        else:
            direction = LAST_TICK_DIRECTION.get(asset_display, 1)
        LAST_TICK_PRICE[asset_display] = price
        LAST_TICK_DIRECTION[asset_display] = direction

        for frame in TIMEFRAMES:
            update_candle(asset_display, frame, price, ts_sec, direction)

        # Build candle list for current view
        all_candles = CANDLES.get(asset_display, {}).get(CURRENT_TIMEFRAME, []).copy()
        curr        = CURRENT_CANDLE.get(asset_display, {}).get(CURRENT_TIMEFRAME)
        if curr:
            if FOOTPRINT_SETTINGS.get("enabled", False):
                live_ticks = CURRENT_FOOTPRINT_TICKS.get(asset_display, {}).get(CURRENT_TIMEFRAME, [])
                curr = dict(curr)
                curr["footprint"] = _build_footprint_rows(
                    curr["low"], curr["high"], live_ticks, FOOTPRINT_SETTINGS.get("rows", 10))
            if all_candles and all_candles[-1]["time"] == curr["time"]:
                all_candles[-1] = curr
            else:
                all_candles.append(curr)
        all_candles.sort(key=lambda x: x["time"])

        # SWEEP_ENGINE / SMC_ENGINE are single global instances, not per-asset. If we
        # run them here unconditionally, every tick from a watched/background pair
        # (a different asset_display, with its own unrelated candle array) feeds into
        # the same engine instance driving the visible chart. Since candle-array
        # lengths differ between assets, that constantly trips the "n < cached_len"
        # reset branch inside update() -> full FVG/OB rebuild from scratch -> the
        # boxes visibly vanish and reappear on almost every tick. Only ever advance
        # these engines using the asset that's actually on screen.
        if asset_display != CURRENT_ASSET:
            return

        # Guard against racing with an in-progress pair switch: start_streaming()
        # resets CANDLES[asset] to {} right before it (re)loads history, so a
        # live tick landing in that gap would otherwise build a 1-candle payload
        # and overwrite the real history that's still on its way in. A genuine
        # active-asset candle list should already have real history in it.
        if len(all_candles) < 2:
            return

        # --- Liquidity Sweep - INCREMENTAL UPDATE (no lag) ---
        sweep_zones = []
        sweep_signals = []
        sweep_stats = {}
        if LIQUIDITY_SETTINGS.get("enabled", False) and len(all_candles) >= 21:
            try:
                # Incremental update - only process new bars
                SWEEP_ENGINE.update(all_candles, allow_repaint=False)
                sweep_zones = SWEEP_ENGINE.get_zones()
                sweep_signals = SWEEP_ENGINE.get_signals()
                sweep_stats = SWEEP_ENGINE.get_stats()
            except Exception as e:
                print(f"⚠️ Sweep engine error: {e}")

        # --- SMC 3D Order Blocks - incremental update ---
        smc_obs = {"bull": [], "bear": []}
        smc_fvgs = {"bull": [], "bear": []}
        smc_stats = {}
        if SMC_SETTINGS.get("enabled", False) and len(all_candles) >= (SMC_ENGINE.swing_len * 2 + 2):
            try:
                SMC_ENGINE.update(all_candles)
                smc_obs = SMC_ENGINE.get_order_blocks()
                smc_fvgs = SMC_ENGINE.get_fvgs()
                smc_stats = SMC_ENGINE.get_stats()
            except Exception as e:
                print(f"⚠️ SMC engine error: {e}")

        # --- X-Ray Vision: buy/sell strength, trend, big-player zones ---
        xray_data = {}
        if XRAY_SETTINGS.get("enabled", False) and len(all_candles) >= 2:
            try:
                xray_data = XRAY_ENGINE.compute(all_candles)
            except Exception as e:
                print(f"⚠️ X-Ray engine error: {e}")

        if True:
            payload = {
                "candles":           all_candles,
                "asset":             CURRENT_ASSET,
                "timeframe":         CURRENT_TIMEFRAME,
                "timeframe_seconds": TIMEFRAMES[CURRENT_TIMEFRAME],
                "server_time":       time.time() + SERVER_TIME_OFFSET,
                "last_candle_time":  curr["time"] if curr else 0,
                "sweep_zones":       sweep_zones,
                "sweep_signals":     sweep_signals,
                "sweep_stats":       sweep_stats,
                "smc_obs":           smc_obs,
                "smc_fvgs":          smc_fvgs,
                "smc_stats":         smc_stats,
                "xray":              xray_data,
            }
            if UI_QUEUE.qsize() < 3:
                UI_QUEUE.put(payload)
    except Exception as e:
        print(f"[process_message]: {e}")
        traceback.print_exc()

# ═══════════════════════════════════════════════
#  DATA LOADING
# ═══════════════════════════════════════════════
async def load_timeframe_data(asset_display, tf_name, period_sec):
    global CANDLES
    internal = DISPLAY_TO_INTERNAL.get(asset_display, "AUDCAD_otc")
    try:
        hist = await CLIENT.get_candles(asset=internal, end_from_time=time.time(),
                                        offset=499 * period_sec, period=period_sec)
        loaded = []
        if isinstance(hist, list):
            for c in hist:
                if not isinstance(c, dict): continue
                if all(k in c for k in ("time","open","high","low","close")):
                    try:
                        ct = (int(c["time"]) // period_sec) * period_sec
                        loaded.append({
                            "time": ct, 
                            "open": float(c["open"]),
                            "high": float(c["high"]), 
                            "low":  float(c["low"]),
                            "close": float(c["close"]),
                            "volume": float(c.get("volume", 0))
                        })
                    except: continue
        loaded.sort(key=lambda x: x["time"])
        CANDLES.setdefault(asset_display, {})[tf_name] = loaded[-499:]
        print(f"✅ {tf_name}: {len(loaded)} candles for {asset_display}")
    except Exception as e:
        print(f"⚠️ Failed {tf_name} for {asset_display}: {e}")

async def connect_to_quotex(email, password):
    global CLIENT
    try:
        CLIENT = Quotex(email=email, password=password, lang="en")
        success, reason = await CLIENT.connect()
        if not success:
            return False, reason
        await CLIENT.change_account("PRACTICE")
        asyncio.create_task(realtime_heartbeat())
        asyncio.create_task(market_activity_ping())
        print("✅ Heartbeat + ping tasks started")
        ws_app   = CLIENT.api.websocket_client.wss
        original = getattr(ws_app, 'on_message', None)
        def handler(ws, msg):
            try: process_message(msg)
            except Exception as e:
                print(f"🔥 handler: {e}")
                traceback.print_exc()
            if original:
                try: return original(ws, msg)
                except: pass
        ws_app.on_message = handler
        return True, ""
    except Exception as e:
        return False, str(e)

async def start_streaming(asset_display, gen):
    global CURRENT_ASSET, CANDLES, CURRENT_CANDLE, SWEEP_ENGINE, SMC_ENGINE, CURRENT_TIMEFRAME
    internal = DISPLAY_TO_INTERNAL.get(asset_display, "AUDCAD_otc")

    def superseded():
        # True if a newer change_asset() call has started since we began.
        return gen != ASSET_SWITCH_GEN

    if superseded(): return
    if CURRENT_ASSET and CLIENT:
        safe_stop_realtime_price(DISPLAY_TO_INTERNAL.get(CURRENT_ASSET, "AUDCAD_otc"))
    CURRENT_ASSET = asset_display
    CURRENT_TIMEFRAME = "1m"  # every pair opens on the 1m chart by default
    CANDLES[asset_display]       = {}
    CURRENT_CANDLE[asset_display] = {}
    CURRENT_FOOTPRINT_TICKS[asset_display] = {}
    LAST_TICK_PRICE.pop(asset_display, None)
    LAST_TICK_DIRECTION.pop(asset_display, None)
    # Reset sweep engine with full reprocess
    SWEEP_ENGINE.reset()
    SMC_ENGINE.reset()
    current_tf = CURRENT_TIMEFRAME
    period_sec = TIMEFRAMES[current_tf]
    await load_timeframe_data(asset_display, current_tf, period_sec)
    if superseded(): return  # a newer pair switch started while we were loading history

    # Process historical data with sweep engine
    all_candles = CANDLES.get(asset_display, {}).get(current_tf, [])
    if all_candles and LIQUIDITY_SETTINGS.get("enabled", False):
        try:
            # Process all bars for initial zones
            for i in range(len(all_candles)):
                is_confirmed = i < len(all_candles) - 1
                SWEEP_ENGINE.process_bar(all_candles, i, is_confirmed)
            SWEEP_ENGINE._last_processed_index = len(all_candles) - 1
            SWEEP_ENGINE._cached_candles = all_candles.copy()
            print(f"🔄 Sweep engine processed {len(all_candles)} candles, zones: {len(SWEEP_ENGINE.get_zones())}")
        except Exception as e:
            print(f"⚠️ Sweep engine init error: {e}")

    if all_candles and SMC_SETTINGS.get("enabled", False):
        try:
            SMC_ENGINE.update(all_candles)
            print(f"🔄 SMC engine processed {len(all_candles)} candles, bull OBs: {len(SMC_ENGINE.bull_obs)}, bear OBs: {len(SMC_ENGINE.bear_obs)}")
        except Exception as e:
            print(f"⚠️ SMC engine init error: {e}")

    if superseded(): return  # don't push stale data for a pair we've already left

    # Send the freshly loaded history to the UI right away — otherwise the chart
    # sits blank/near-empty until the next live tick or a manual timeframe click.
    _push()

    await CLIENT.start_realtime_price(internal, 1)
    async def _load_rest():
        for tf, ps in TIMEFRAMES.items():
            if superseded(): return
            if tf != current_tf:
                await load_timeframe_data(asset_display, tf, ps)
    asyncio.create_task(_load_rest())

# ═══════════════════════════════════════════════
#  EEL EXPOSED FUNCTIONS
# ═══════════════════════════════════════════════
@eel.expose
def login(email, password):
    def run():
        try:
            future = asyncio.run_coroutine_threadsafe(connect_to_quotex(email, password), ASYNC_LOOP)
            success, reason = future.result()
            if success: eel.onLoginSuccess()()
            else:        eel.onLoginError(reason)()
        except Exception as e:
            eel.onLoginError(str(e))()
    threading.Thread(target=run, daemon=True).start()

@eel.expose
def change_asset(asset_display):
    global ASSET_SWITCH_GEN
    with ASSET_SWITCH_LOCK:
        ASSET_SWITCH_GEN += 1
        gen = ASSET_SWITCH_GEN
    def run():
        try:
            asyncio.run_coroutine_threadsafe(start_streaming(asset_display, gen), ASYNC_LOOP).result()
        except Exception as e:
            print(f"change_asset error: {e}")
    threading.Thread(target=run, daemon=True).start()

@eel.expose
def change_timeframe(tf):
    global CURRENT_TIMEFRAME
    if tf not in TIMEFRAMES: return
    CURRENT_TIMEFRAME = tf
    if tf not in CANDLES.get(CURRENT_ASSET, {}):
        def _load():
            try:
                asyncio.run_coroutine_threadsafe(
                    load_timeframe_data(CURRENT_ASSET, tf, TIMEFRAMES[tf]), ASYNC_LOOP).result()
                _push()
            except Exception as e:
                print(f"load missing tf {tf}: {e}")
        threading.Thread(target=_load, daemon=True).start()
        return
    _push()

def _push():
    tf = CURRENT_TIMEFRAME
    all_candles = CANDLES.get(CURRENT_ASSET, {}).get(tf, []).copy()
    curr = CURRENT_CANDLE.get(CURRENT_ASSET, {}).get(tf)
    if curr:
        if FOOTPRINT_SETTINGS.get("enabled", False):
            live_ticks = CURRENT_FOOTPRINT_TICKS.get(CURRENT_ASSET, {}).get(tf, [])
            curr = dict(curr)
            curr["footprint"] = _build_footprint_rows(
                curr["low"], curr["high"], live_ticks, FOOTPRINT_SETTINGS.get("rows", 10))
        if all_candles and all_candles[-1]["time"] == curr["time"]:
            all_candles[-1] = curr
        else:
            all_candles.append(curr)
    all_candles.sort(key=lambda x: x["time"])
    
    # Liquidity Sweep - incremental update
    sweep_zones = []
    sweep_signals = []
    sweep_stats = {}
    if LIQUIDITY_SETTINGS.get("enabled", False) and len(all_candles) >= 21:
        try:
            SWEEP_ENGINE.update(all_candles, allow_repaint=False)
            sweep_zones = SWEEP_ENGINE.get_zones()
            sweep_signals = SWEEP_ENGINE.get_signals()
            sweep_stats = SWEEP_ENGINE.get_stats()
        except Exception as e:
            print(f"⚠️ Sweep engine push error: {e}")
    
    # SMC 3D Order Blocks - incremental update
    smc_obs = {"bull": [], "bear": []}
    smc_fvgs = {"bull": [], "bear": []}
    smc_stats = {}
    if SMC_SETTINGS.get("enabled", False) and len(all_candles) >= (SMC_ENGINE.swing_len * 2 + 2):
        try:
            SMC_ENGINE.update(all_candles)
            smc_obs = SMC_ENGINE.get_order_blocks()
            smc_fvgs = SMC_ENGINE.get_fvgs()
            smc_stats = SMC_ENGINE.get_stats()
        except Exception as e:
            print(f"⚠️ SMC engine push error: {e}")

    # X-Ray Vision - buy/sell strength, trend, big-player zones
    xray_data = {}
    if XRAY_SETTINGS.get("enabled", False) and len(all_candles) >= 2:
        try:
            xray_data = XRAY_ENGINE.compute(all_candles)
        except Exception as e:
            print(f"⚠️ X-Ray engine push error: {e}")

    payload = {
        "candles": all_candles,
        "asset": CURRENT_ASSET,
        "timeframe": tf,
        "timeframe_seconds": TIMEFRAMES[tf],
        "server_time": time.time() + SERVER_TIME_OFFSET,
        "last_candle_time": curr["time"] if curr else 0,
        "sweep_zones": sweep_zones,
        "sweep_signals": sweep_signals,
        "sweep_stats": sweep_stats,
        "smc_obs": smc_obs,
        "smc_fvgs": smc_fvgs,
        "smc_stats": smc_stats,
        "xray": xray_data,
    }
    if UI_QUEUE.qsize() < 3:
        UI_QUEUE.put(payload)

@eel.expose
def add_watch(asset_display):
    def run():
        if asset_display not in WATCHED_ASSETS:
            WATCHED_ASSETS.add(asset_display)
            asyncio.run_coroutine_threadsafe(
                load_timeframe_data(asset_display, CURRENT_TIMEFRAME, TIMEFRAMES[CURRENT_TIMEFRAME]),
                ASYNC_LOOP).result()
            internal = DISPLAY_TO_INTERNAL.get(asset_display)
            if internal:
                asyncio.run_coroutine_threadsafe(CLIENT.start_realtime_price(internal, 1), ASYNC_LOOP).result()
    threading.Thread(target=run, daemon=True).start()

@eel.expose
def get_asset_categories():  return ASSET_CATEGORIES
@eel.expose
def get_timeframes():         return list(TIMEFRAMES.keys())
@eel.expose
def get_candle_colors():      return CANDLE_COLORS
@eel.expose
def get_liquidity_settings(): return LIQUIDITY_SETTINGS

@eel.expose
def apply_candle_colors(colors):
    global CANDLE_COLORS
    CANDLE_COLORS = colors
    eel.updateCandleColors(colors)()

@eel.expose
def get_wallpaper_settings():
    """Return current wallpaper settings plus the image as a data URL (if any) so the
    frontend can apply it immediately on load without a second round trip."""
    out = dict(WALLPAPER_SETTINGS)
    out["dataUrl"] = ""
    fname = WALLPAPER_SETTINGS.get("filename", "")
    if fname:
        fpath = os.path.join(WALLPAPER_DIR, fname)
        if os.path.exists(fpath):
            try:
                import base64, mimetypes
                mime = mimetypes.guess_type(fpath)[0] or "image/png"
                with open(fpath, "rb") as f:
                    b64 = base64.b64encode(f.read()).decode("ascii")
                out["dataUrl"] = f"data:{mime};base64,{b64}"
            except Exception as e:
                print(f"⚠️ wallpaper read error: {e}")
    return out

@eel.expose
def set_wallpaper(data_url, opacity=0.35, blur=0, fit="cover", zoom=1.0, pan_x=0, pan_y=0):
    """Persist an uploaded wallpaper image (sent as a base64 data URL) to disk and save
    its settings — including zoom/pan framing — so it survives a restart."""
    global WALLPAPER_SETTINGS
    try:
        import base64, re as _re
        os.makedirs(WALLPAPER_DIR, exist_ok=True)
        m = _re.match(r'^data:(image/[\w.+-]+);base64,(.*)$', data_url or "", _re.DOTALL)
        if not m:
            return {"ok": False, "error": "Invalid image data"}
        mime, b64 = m.group(1), m.group(2)
        ext_map = {"image/png": "png", "image/jpeg": "jpg", "image/jpg": "jpg",
                   "image/webp": "webp", "image/gif": "gif"}
        ext = ext_map.get(mime, "png")
        filename = f"wallpaper.{ext}"
        fpath = os.path.join(WALLPAPER_DIR, filename)
        raw = base64.b64decode(b64)
        # Basic size guard (20 MB) to avoid accidental huge uploads choking disk/IPC
        if len(raw) > 20 * 1024 * 1024:
            return {"ok": False, "error": "Image too large (max 20MB)"}
        with open(fpath, "wb") as f:
            f.write(raw)
        # Remove any stale wallpaper file with a different extension
        for old_ext in set(ext_map.values()):
            if old_ext != ext:
                stale = os.path.join(WALLPAPER_DIR, f"wallpaper.{old_ext}")
                if os.path.exists(stale):
                    try: os.remove(stale)
                    except Exception: pass
        WALLPAPER_SETTINGS.update({
            "enabled":  True,
            "filename": filename,
            "opacity":  float(opacity),
            "blur":     float(blur),
            "fit":      fit,
            "zoom":     float(zoom),
            "pan_x":    float(pan_x),
            "pan_y":    float(pan_y),
        })
        _save_wallpaper_meta()
        return {"ok": True}
    except Exception as e:
        print(f"⚠️ set_wallpaper error: {e}")
        return {"ok": False, "error": str(e)}

@eel.expose
def update_wallpaper_settings(settings):
    """Update opacity/blur/fit/enabled without re-uploading the image."""
    global WALLPAPER_SETTINGS
    WALLPAPER_SETTINGS.update({k: v for k, v in settings.items() if k in WALLPAPER_SETTINGS})
    _save_wallpaper_meta()
    return dict(WALLPAPER_SETTINGS)

@eel.expose
def clear_wallpaper():
    global WALLPAPER_SETTINGS
    fname = WALLPAPER_SETTINGS.get("filename", "")
    if fname:
        fpath = os.path.join(WALLPAPER_DIR, fname)
        if os.path.exists(fpath):
            try: os.remove(fpath)
            except Exception: pass
    WALLPAPER_SETTINGS.update({"enabled": False, "filename": ""})
    _save_wallpaper_meta()
    return {"ok": True}

@eel.expose
def update_liquidity_settings(settings):
    global LIQUIDITY_SETTINGS, SWEEP_ENGINE
    LIQUIDITY_SETTINGS.update(settings)
    SWEEP_ENGINE.swing_len = settings.get('swing_len', 10)
    SWEEP_ENGINE.zone_pad = settings.get('zone_pad', 0.5)
    SWEEP_ENGINE.max_zones = settings.get('max_zones', 8)
    SWEEP_ENGINE.zone_expiry = settings.get('zone_expiry', 300)
    SWEEP_ENGINE.min_dist = settings.get('min_dist', 1.5)
    SWEEP_ENGINE.sweep_bars = settings.get('sweep_bars', 3)
    SWEEP_ENGINE.filt_vol = settings.get('filt_vol', False)
    SWEEP_ENGINE.vol_mult = settings.get('vol_mult', 1.0)
    SWEEP_ENGINE.filt_wick = settings.get('filt_wick', True)
    # Force full re-processing only when settings change
    SWEEP_ENGINE.reset()
    tf = CURRENT_TIMEFRAME
    all_candles = CANDLES.get(CURRENT_ASSET, {}).get(tf, [])
    if all_candles and LIQUIDITY_SETTINGS.get("enabled", False):
        try:
            for i in range(len(all_candles)):
                is_confirmed = i < len(all_candles) - 1
                SWEEP_ENGINE.process_bar(all_candles, i, is_confirmed)
            SWEEP_ENGINE._last_processed_index = len(all_candles) - 1
            SWEEP_ENGINE._cached_candles = all_candles.copy()
        except Exception as e:
            print(f"⚠️ Sweep engine update error: {e}")
    _push()

@eel.expose
def get_smc_settings(): return SMC_SETTINGS

@eel.expose
def update_smc_settings(settings):
    global SMC_SETTINGS, SMC_ENGINE
    SMC_SETTINGS.update(settings)
    SMC_ENGINE.swing_len = settings.get('swing_len', 5)
    SMC_ENGINE.ob_mode = settings.get('ob_mode', 'length')
    SMC_ENGINE.ob_last = settings.get('ob_last', 5)
    SMC_ENGINE.mitigation = settings.get('mitigation', 'close')
    SMC_ENGINE.show_breakers = settings.get('show_breakers', False)
    SMC_ENGINE.overlap_filter = settings.get('overlap_filter', True)
    SMC_ENGINE.fvg_enabled = settings.get('fvg_enabled', False)
    SMC_ENGINE.fvg_last = settings.get('fvg_last', 5)
    SMC_ENGINE.fvg_threshold = settings.get('fvg_threshold', 0.0)
    SMC_ENGINE.fvg_mitigation = settings.get('fvg_mitigation', 'close')
    SMC_ENGINE.fvg_breakers = settings.get('fvg_breakers', False)
    # Force full re-processing only when settings change
    SMC_ENGINE.reset()
    tf = CURRENT_TIMEFRAME
    all_candles = CANDLES.get(CURRENT_ASSET, {}).get(tf, [])
    if all_candles and SMC_SETTINGS.get("enabled", False):
        try:
            SMC_ENGINE.update(all_candles)
        except Exception as e:
            print(f"⚠️ SMC engine update error: {e}")
    _push()

@eel.expose
def get_xray_settings(): return XRAY_SETTINGS

@eel.expose
def update_xray_settings(settings):
    global XRAY_SETTINGS, XRAY_ENGINE
    XRAY_SETTINGS.update(settings)
    XRAY_ENGINE.trend_period = settings.get('trend_period', 14)
    XRAY_ENGINE.big_player_mult = settings.get('big_player_mult', 1.8)
    _push()

@eel.expose
def get_footprint_settings(): return FOOTPRINT_SETTINGS

@eel.expose
def update_footprint_settings(settings):
    global FOOTPRINT_SETTINGS
    FOOTPRINT_SETTINGS.update(settings)
    _push()

@eel.expose
def show_alert(asset, direction, price): pass

# ═══════════════════════════════════════════════
#  HTML  –  LOGIN PAGE
# ═══════════════════════════════════════════════
def write_login_html():
    with open("web/login.html", "w", encoding="utf-8") as f:
        f.write(r'''<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<title>RisKy-X Premium</title>
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<script src="/eel.js"></script>
<link rel="stylesheet" href="https://cdnjs.cloudflare.com/ajax/libs/font-awesome/6.5.1/css/all.min.css">
<style>
*{margin:0;padding:0;box-sizing:border-box;font-family:"Segoe UI",system-ui}
body{background:radial-gradient(circle at top,#0d001a,#050010);color:#fff;height:100vh;overflow:hidden}

#particles{position:fixed;inset:0;pointer-events:none;z-index:0}
.particle{position:absolute;border-radius:50%;animation:float linear infinite;opacity:0}
@keyframes float{0%{transform:translateY(100vh) scale(0);opacity:0}
 10%{opacity:0.6} 90%{opacity:0.3} 100%{transform:translateY(-10vh) scale(1);opacity:0}}

.login{position:absolute;inset:0;display:flex;align-items:center;justify-content:center;
  opacity:1;pointer-events:auto;transition:.6s;z-index:1}

.card{width:380px;padding:36px;background:linear-gradient(160deg,#0f0525,#050010);
  border-radius:22px;border:1px solid rgba(123,0,255,.3);
  box-shadow:0 0 60px rgba(123,0,255,.2),0 0 120px rgba(0,255,234,.05)}

.card-logo{text-align:center;margin-bottom:20px}
.card-logo .icon{font-size:42px;margin-bottom:8px;
  background:linear-gradient(135deg,#7b00ff,#00ffea);
  -webkit-background-clip:text;-webkit-text-fill-color:transparent}
.card h2{text-align:center;font-size:22px;font-weight:800;
  background:linear-gradient(90deg,#7b00ff,#00ffea);
  -webkit-background-clip:text;-webkit-text-fill-color:transparent}
.card p{text-align:center;font-size:13px;color:#8888bb;margin:6px 0 18px}

.input-group{position:relative}
.input{width:100%;padding:13px 42px 13px 14px;margin:8px 0;
  background:#0d0020;border:1px solid rgba(123,0,255,.3);border-radius:12px;color:#fff;
  font-size:14px;transition:.3s}
.input:focus{outline:none;border-color:#7b00ff;box-shadow:0 0 0 3px rgba(123,0,255,.2)}
.toggle-pass{position:absolute;right:14px;top:50%;transform:translateY(-50%);cursor:pointer;color:#666}

.login-btn{width:100%;padding:14px;margin-top:16px;
  background:linear-gradient(90deg,#7b00ff,#00ffea);
  border:none;border-radius:14px;font-weight:bold;font-size:15px;color:#fff;
  cursor:pointer;transition:.3s;box-shadow:0 0 20px rgba(123,0,255,.4)}
.login-btn:hover{box-shadow:0 0 35px rgba(0,255,234,.5)}
.login-btn:disabled{opacity:.5;cursor:not-allowed}

.spinner{display:none;width:26px;height:26px;border:3px solid rgba(255,255,255,.2);
  border-top:3px solid #00ffea;border-radius:50%;animation:spin 1s linear infinite;margin:14px auto 0}
@keyframes spin{to{transform:rotate(360deg)}}
.error{color:#ff6b6b;text-align:center;margin-top:10px;font-size:13px}

.footer{position:absolute;bottom:14px;width:100%;text-align:center;
  font-size:13px;color:rgba(255,255,255,.3);z-index:1}
.footer span{color:#7b00ff}
</style>
</head>
<body>
<div id="particles"></div>

<div class="login" id="loginPage">
  <div class="card">
    <div class="card-logo">
      <div class="icon">🔥</div>
      <h2>RisKy-X Premium</h2>
      <p>Developed by RisKy-X — Sign in to continue</p>
    </div>
    <input class="input" id="email" placeholder="Email" type="email">
    <div class="input-group">
      <input class="input" id="password" type="password" placeholder="Password">
      <i class="fa-solid fa-eye toggle-pass" id="togglePass"></i>
    </div>
    <button class="login-btn" id="loginBtn" onclick="doLogin()">Login</button>
    <div class="spinner" id="spinner"></div>
    <div class="error" id="error"></div>
  </div>
</div>

<div class="footer">RisKy-X Premium — Developed by <span>RisKy-X</span> © 2026</div>

<script>
const pc = document.getElementById('particles');
for(let i=0;i<40;i++){
  const d = document.createElement('div');
  d.className='particle';
  const size = Math.random()*4+2;
  d.style.cssText=`width:${size}px;height:${size}px;left:${Math.random()*100}%;
    background:${Math.random()>.5?'#7b00ff':'#00ffea'};
    animation-duration:${Math.random()*12+8}s;animation-delay:${Math.random()*10}s`;
  pc.appendChild(d);
}

document.getElementById('togglePass').onclick=()=>{
  const p=document.getElementById('password');
  p.type=p.type==='password'?'text':'password';
  document.getElementById('togglePass').classList.toggle('fa-eye-slash');
};

async function doLogin(){
  const email=document.getElementById('email').value.trim();
  const password=document.getElementById('password').value;
  if(!email||!password){document.getElementById('error').textContent='Email and password required';return;}
  document.getElementById('spinner').style.display='block';
  document.getElementById('error').textContent='';
  document.getElementById('loginBtn').disabled=true;
  try{await eel.login(email,password)();}
  catch{document.getElementById('spinner').style.display='none';
    document.getElementById('loginBtn').disabled=false;
    document.getElementById('error').textContent='Connection failed';}
}
document.getElementById('password').addEventListener('keydown',e=>{if(e.key==='Enter')doLogin();});

eel.expose(onLoginSuccess);
function onLoginSuccess(){window.location.href='chart.html';}
eel.expose(onLoginError);
function onLoginError(msg){
  document.getElementById('spinner').style.display='none';
  document.getElementById('loginBtn').disabled=false;
  document.getElementById('error').textContent=msg||'Login failed';
}
</script>
</body>
</html>''')

# ═══════════════════════════════════════════════
#  HTML  –  CHART PAGE (CLEAN - NO DOTS, WITH ZONE PERCENTAGES, HD/160FPS)
# ═══════════════════════════════════════════════
def write_chart_html():
    with open("web/chart.html", "w", encoding="utf-8") as f:
        f.write(r'''<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1.0">
<title>RisKy-X Premium Chart</title>
<script src="/eel.js"></script>
<style>
:root{
  --bg:#0b0d10; --bg-soft:#101317; --panel:#14171c; --border:#23272e;
  --border-soft:#1b1e23; --accent:#00ffea; --accent-dim:#00ffea33;
  --accent-glow:rgba(0,255,234,.35); --text:#cbd5e1; --text-dim:#7a8290;
  --text-faint:#4b515c; --up:#7ea816; --down:#e0312b;
}
:root[data-theme="light"]{
  --bg:#f4f6f8; --bg-soft:#e8ebef; --panel:#ffffff; --border:#d5dae0;
  --border-soft:#e3e7ec; --accent:#0891b2; --accent-dim:#0891b226;
  --accent-glow:rgba(8,145,178,.30); --text:#1c2128; --text-dim:#5b6572;
  --text-faint:#8a93a0; --up:#0a8f3c; --down:#d1342b;
}
*{margin:0;padding:0;box-sizing:border-box}
html,body{font-family:'Segoe UI',system-ui;background:var(--bg);color:var(--text);
  overflow:hidden;height:100vh;width:100vw;transition:background .25s,color .25s}

#chart-container{width:100%;height:100%;position:relative;background:var(--bg)}
#wp-layer{position:absolute;inset:0;z-index:0;pointer-events:none;
  background-repeat:no-repeat;background-position:center;background-size:cover;
  opacity:0;transition:opacity .25s;filter:none}
#wp-layer.active{opacity:1}
canvas{display:block;position:absolute;image-rendering:auto}
#main-canvas{top:0;left:0;cursor:crosshair}
#price-canvas{right:0;top:0;width:65px;background:var(--bg);border-left:1px solid var(--border-soft)}
#time-canvas{bottom:0;left:0;height:30px;background:var(--bg);border-top:1px solid var(--border-soft)}
#corner{position:absolute;bottom:0;right:0;width:65px;height:30px;
  background:var(--bg);border-left:1px solid var(--border-soft);border-top:1px solid var(--border-soft)}

#watermark{position:absolute;top:50%;left:50%;transform:translate(-50%,-50%);
  font-size:64px;font-weight:900;pointer-events:none;z-index:0;
  background:linear-gradient(135deg,rgba(0,255,234,.07),rgba(0,255,234,.03));
  -webkit-background-clip:text;-webkit-text-fill-color:transparent;user-select:none;
  letter-spacing:4px}

#topbar{position:absolute;top:0;left:0;width:calc(100% - 65px);height:38px;
  background:rgba(16,19,23,.92);backdrop-filter:blur(12px);
  border-bottom:1px solid var(--border);display:flex;align-items:center;
  padding:0 12px;gap:8px;z-index:200}
.tb-logo{font-weight:900;font-size:14px;color:var(--accent);
  letter-spacing:1px;white-space:nowrap;text-shadow:0 0 12px var(--accent-glow)}
.tb-badge{font-size:9px;background:var(--accent-dim);border:1px solid #00ffea55;
  border-radius:20px;padding:1px 7px;color:var(--accent);white-space:nowrap}
.tb-sep{width:1px;height:20px;background:var(--border);flex-shrink:0}
.tb-asset{font-weight:700;font-size:13px;color:#fff}
.tb-tf{font-size:11px;background:var(--panel);border:1px solid var(--border);
  border-radius:20px;padding:2px 9px;color:var(--text-dim);cursor:pointer}
.tb-tf.active{background:var(--accent-dim);border-color:var(--accent);color:var(--accent)}
.tb-fps{font-size:10px;color:var(--text-faint);font-family:monospace;white-space:nowrap}
.spacer{flex:1}

.tb-group{display:flex;align-items:center;gap:2px}
.tb-icon-btn{display:flex;align-items:center;gap:5px;padding:5px 9px;background:transparent;
  border:1px solid transparent;border-radius:7px;font-size:11.5px;cursor:pointer;
  color:var(--text-dim);transition:.15s;white-space:nowrap}
.tb-icon-btn:hover{background:var(--panel);color:var(--text);border-color:var(--border)}
.tb-icon-btn .ico{font-size:13px;line-height:1}
.tb-vsep{width:1px;height:18px;background:var(--border);margin:0 4px;flex-shrink:0}

.tb-btn{padding:4px 10px;background:var(--panel);border:1px solid var(--border);
  border-radius:8px;font-size:11px;cursor:pointer;color:var(--text-dim);transition:.2s;white-space:nowrap}

/* Quotex-style multi-pair tab strip, directly under the topbar */
#pairbar{position:absolute;top:38px;left:0;width:calc(100% - 65px);height:36px;
  background:rgba(13,16,20,.92);backdrop-filter:blur(10px);
  border-bottom:1px solid var(--border);display:flex;align-items:center;
  gap:4px;padding:0 8px;z-index:190;overflow-x:auto;overflow-y:hidden;scrollbar-width:thin}
#pairbar::-webkit-scrollbar{height:4px}
#pairbar::-webkit-scrollbar-thumb{background:var(--border);border-radius:2px}
.pair-tab{display:flex;align-items:center;gap:6px;padding:5px 10px;border-radius:7px;
  font-size:12px;font-weight:600;color:var(--text-dim);background:transparent;
  border:1px solid transparent;cursor:pointer;white-space:nowrap;flex-shrink:0;transition:.15s;
  user-select:none}
.pair-tab:hover{background:var(--panel);color:var(--text)}
.pair-tab.active{background:var(--accent-dim);border-color:var(--accent);color:var(--accent)}
.pair-tab .pt-close{font-size:13px;color:var(--text-faint);line-height:1;padding:0 1px;
  border-radius:3px}
.pair-tab .pt-close:hover{color:var(--down);background:rgba(224,49,43,.15)}
.pair-tab .pt-otc{font-size:8px;color:var(--text-faint);background:var(--bg-soft);
  border-radius:8px;padding:1px 4px;flex-shrink:0}
.pairbar-add{display:flex;align-items:center;justify-content:center;width:28px;height:28px;
  border-radius:7px;background:transparent;border:1px solid var(--border);color:var(--text-dim);
  cursor:pointer;font-size:15px;flex-shrink:0;transition:.15s}
.pairbar-add:hover{background:var(--panel);color:var(--accent);border-color:var(--accent)}
.tb-btn:hover{background:#1a1e24;color:var(--text)}

#tools-panel{position:absolute;top:42px;left:12px;display:none;flex-direction:column;gap:2px;
  background:rgba(16,19,23,.97);backdrop-filter:blur(14px);border:1px solid var(--border);
  border-radius:12px;padding:6px;z-index:210;min-width:180px;box-shadow:0 8px 24px rgba(0,0,0,.5)}
#tools-panel.active{display:flex}
.draw-tool-btn{display:flex;align-items:center;gap:10px;padding:8px 10px;background:transparent;
  border:1px solid transparent;border-radius:8px;cursor:pointer;color:var(--text);font-size:12.5px;
  text-align:left;transition:.15s;width:100%}
.draw-tool-btn:hover{background:var(--panel)}
.draw-tool-btn.active{background:var(--accent-dim);border-color:var(--accent);color:var(--accent)}
.draw-tool-btn .dt-ico{width:18px;text-align:center;font-size:14px;flex-shrink:0}
.draw-tool-btn.dt-danger{color:var(--down)}
.draw-tool-btn.dt-danger:hover{background:rgba(224,49,43,.12)}
.dt-sep{height:1px;background:var(--border);margin:4px 2px}
.dt-row{display:flex;align-items:center;justify-content:space-between;padding:6px 10px}
.dt-row-label{font-size:12px;color:var(--text-dim)}
#draw-color{width:34px;height:24px;border:1px solid var(--border);border-radius:6px;background:transparent;cursor:pointer;padding:0}

#info-panel{position:absolute;top:82px;left:10px;background:rgba(16,19,23,.94);
  backdrop-filter:blur(12px);border:1px solid var(--border);border-radius:10px;
  padding:8px 12px;font-size:11px;min-width:150px;z-index:100;display:none}
.info-header{display:flex;justify-content:space-between;align-items:center;
  margin-bottom:5px;padding-bottom:5px;border-bottom:1px solid var(--border-soft)}
.i-sym{font-weight:700;font-size:12px;color:#fff}
.i-tf{background:var(--panel);padding:1px 7px;border-radius:20px;font-size:9px;color:var(--text-dim)}
.info-row{display:flex;justify-content:space-between;margin:2px 0;font-size:11px}
.info-label{color:var(--text-faint)}
.info-value{font-weight:600;color:var(--text);font-family:monospace}
.ohlc-grid{display:grid;grid-template-columns:repeat(4,1fr);gap:4px;
  margin-top:5px;padding-top:5px;border-top:1px solid var(--border-soft)}
.ohlc-item{text-align:center}
.ohlc-label{font-size:8px;color:var(--text-faint);margin-bottom:1px}
.ohlc-value{font-size:11px;font-weight:700;font-family:monospace}
.up{color:var(--up)}.down{color:var(--down)}

.price-line{position:absolute;left:0;height:1px;pointer-events:none;z-index:50;
  background:repeating-linear-gradient(to right,transparent,transparent 4px,currentColor 4px,currentColor 8px)}
.last-price-label{position:absolute;right:0;width:65px;transform:translateY(-50%);
  color:#fff;padding:8px 4px;font-size:12px;font-weight:bold;font-family:monospace;
  z-index:60;text-align:center;border-radius:4px 0 0 4px;transition:.15s}
.last-price-label .price{display:block;font-size:12px;margin-bottom:3px}
.last-price-label .timer{font-size:11px;background:rgba(0,0,0,.4);padding:2px 4px;border-radius:3px}

#loading{position:absolute;top:50%;left:50%;transform:translate(-50%,-50%);
  text-align:center;z-index:1000}
.spinner{width:40px;height:40px;border:3px solid var(--accent-dim);
  border-top:3px solid var(--accent);border-radius:50%;animation:spin 1s linear infinite;margin:0 auto 12px}
@keyframes spin{to{transform:rotate(360deg)}}

#menu-button{position:absolute;bottom:46px;left:16px;width:48px;height:48px;
  background:rgba(16,19,23,.9);backdrop-filter:blur(10px);
  border:1px solid var(--border);border-radius:14px;
  display:flex;align-items:center;justify-content:center;cursor:pointer;
  z-index:200;box-shadow:0 4px 16px rgba(0,0,0,.35);transition:.3s}
#menu-button:hover{background:#1a1e24;transform:translateY(-2px);
  box-shadow:0 6px 24px var(--accent-glow);border-color:var(--accent)}
.menu-lines{display:flex;flex-direction:column;gap:4px}
.menu-lines span{width:18px;height:2px;background:var(--accent);border-radius:2px;transition:.3s}

/* ── Floating bottom-right tool cluster (video-style) ── */
#tool-cluster{position:absolute;bottom:38px;right:75px;display:flex;align-items:center;gap:2px;
  background:rgba(16,19,23,.92);backdrop-filter:blur(10px);border:1px solid var(--border);
  border-radius:10px;padding:4px;z-index:200;box-shadow:0 4px 14px rgba(0,0,0,.4)}
.tc-btn{width:30px;height:30px;display:flex;align-items:center;justify-content:center;
  background:transparent;border:none;border-radius:7px;color:var(--text-dim);cursor:pointer;
  font-size:14px;transition:.15s}
.tc-btn:hover{background:var(--panel);color:var(--accent)}
.tc-btn:active{transform:scale(.92)}
.tc-sep{width:1px;height:18px;background:var(--border);margin:0 3px;flex-shrink:0}
.tc-color-dot{width:14px;height:14px;border-radius:50%;
  background:conic-gradient(red,yellow,lime,cyan,blue,magenta,red);border:1px solid #0008}

#replay-bar{position:absolute;bottom:38px;left:50%;transform:translateX(-50%);display:none;
  align-items:center;gap:10px;background:rgba(16,19,23,.92);backdrop-filter:blur(10px);
  border:1px solid var(--border);border-radius:10px;padding:6px 12px;z-index:199;
  font-size:11px;color:var(--text-dim);box-shadow:0 4px 14px rgba(0,0,0,.4)}
#replay-bar.active{display:flex}
.rp-btn{background:transparent;border:none;color:var(--text-dim);cursor:pointer;font-size:14px;padding:2px 6px}
.rp-btn:hover{color:var(--accent)}

/* ── Floating per-drawing toolbar (TradingView style) ── */
#dt-toolbar{position:absolute;display:none;align-items:center;gap:3px;
  background:#161a20;border:1px solid #2a2f38;border-radius:9px;padding:5px 6px;
  z-index:260;box-shadow:0 6px 20px rgba(0,0,0,.55);transform:translate(-50%,8px)}
#dt-toolbar.active{display:flex}
.dtb-btn{width:30px;height:30px;display:flex;align-items:center;justify-content:center;
  background:transparent;border:none;border-radius:7px;color:#cbd0d8;cursor:pointer;
  font-size:14px;transition:.15s}
.dtb-btn:hover{background:#23272f}
.dtb-drag{cursor:grab;color:#6b7280;letter-spacing:-2px}
.dtb-sep{width:1px;height:20px;background:#2a2f38;margin:0 2px;flex-shrink:0}
.dtb-danger:hover{background:rgba(224,49,43,.18);color:var(--down)}

.dtb-color-wrap{position:relative;width:30px;height:30px;display:flex;align-items:center;justify-content:center;
  border-radius:7px;cursor:pointer}
.dtb-color-wrap:hover{background:#23272f}
.dtb-color-wrap input[type=color]{position:absolute;inset:0;opacity:0;cursor:pointer;width:100%;height:100%}
.dtb-color-swatch{width:18px;height:4px;border-radius:2px;pointer-events:none;background:#00ffea}

.dtb-style-wrap{position:relative}
.dtb-style-wrap .dtb-btn{width:46px;gap:4px}
.dtb-style-line{display:block;width:18px;height:0;border-top:2px solid #cbd0d8;pointer-events:none}
.dtb-style-line.solid{border-top-style:solid}
.dtb-style-line.dashed{border-top-style:dashed}
.dtb-style-line.dotted{border-top-style:dotted}
.dtb-caret{font-size:9px;color:#6b7280;pointer-events:none}
.dtb-style-menu{position:absolute;top:36px;left:0;display:none;flex-direction:column;gap:2px;
  background:#161a20;border:1px solid #2a2f38;border-radius:8px;padding:5px;z-index:261;
  box-shadow:0 6px 20px rgba(0,0,0,.55)}
.dtb-style-menu.active{display:flex}
.dtb-style-opt{padding:8px 14px;border-radius:6px;cursor:pointer;display:flex;align-items:center}
.dtb-style-opt:hover{background:#23272f}
.dtb-style-opt .dtb-style-line{width:28px;border-top-color:#cbd0d8}

.modal-overlay{position:fixed;inset:0;background:rgba(0,0,0,.75);
  display:flex;align-items:center;justify-content:center;z-index:1000;
  opacity:0;visibility:hidden;transition:.35s}
.modal-overlay.active{opacity:1;visibility:visible}
.modal-card{background:linear-gradient(160deg,#15181d,#0c0e11);
  border:1px solid var(--border);border-radius:18px;
  width:90%;max-width:480px;max-height:82vh;overflow:hidden;
  transform:translateY(20px);transition:.35s cubic-bezier(.175,.885,.32,1.275)}
.modal-overlay.active .modal-card{transform:translateY(0)}
.modal-header{padding:18px 22px;background:rgba(0,255,234,.05);
  border-bottom:1px solid var(--border);
  display:flex;justify-content:space-between;align-items:center}
.modal-title{font-size:17px;font-weight:700;color:#e8fffd}
.close-btn{background:none;border:none;color:var(--text-faint);font-size:22px;cursor:pointer;
  padding:4px;border-radius:6px;transition:.2s}
.close-btn:hover{background:var(--accent-dim);color:var(--accent)}
.modal-body{padding:20px;overflow-y:auto;max-height:calc(82vh - 80px)}
.modal-body::-webkit-scrollbar{width:5px}
.modal-body::-webkit-scrollbar-thumb{background:var(--border);border-radius:10px}

.menu-item{padding:13px 16px;cursor:pointer;display:flex;align-items:center;gap:12px;
  transition:.2s;border-radius:10px;margin-bottom:4px;border:1px solid transparent}
.menu-item:hover{background:var(--accent-dim);border-color:#00ffea33;transform:translateX(4px)}
.menu-icon{width:32px;height:32px;display:flex;align-items:center;justify-content:center;
  background:var(--panel);border-radius:8px;font-size:16px}
.menu-text{font-size:14px;color:var(--text);font-weight:500}

.settings-group{margin-bottom:18px}
.settings-label{display:block;margin-bottom:8px;font-size:13px;color:var(--text-dim);font-weight:500}
.ctrl{width:100%;padding:10px 12px;background:var(--bg-soft);
  border:1px solid var(--border);border-radius:10px;color:var(--text);font-size:13px;transition:.2s}
.ctrl:focus{outline:none;border-color:var(--accent);box-shadow:0 0 0 3px var(--accent-dim)}

.tf-grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(72px,1fr));gap:10px}
.tf-btn{padding:12px;background:var(--bg-soft);border:1px solid var(--border);
  border-radius:10px;color:var(--text-dim);font-size:13px;cursor:pointer;text-align:center;
  transition:.2s;font-weight:600}
.tf-btn:hover{background:var(--accent-dim);border-color:var(--accent);color:var(--accent);transform:translateY(-2px)}
.tf-btn.active{background:var(--accent-dim);border-color:var(--accent);color:var(--accent);
  font-weight:bold;box-shadow:0 4px 12px var(--accent-glow)}

.search-wrap{position:relative;margin-bottom:16px}
.search-input{width:100%;padding:11px 14px 11px 40px;background:var(--bg-soft);
  border:1px solid var(--border);border-radius:10px;color:#fff;font-size:14px;
  outline:none;transition:.2s}
.search-input:focus{border-color:var(--accent);box-shadow:0 0 0 3px var(--accent-dim)}
.search-ico{position:absolute;left:13px;top:50%;transform:translateY(-50%);color:var(--text-faint)}
.sym-item{padding:13px 16px;border-radius:12px;cursor:pointer;
  display:flex;align-items:center;gap:10px;transition:.2s;margin-bottom:6px;
  background:var(--bg-soft);border:1px solid transparent}
.sym-item:hover{background:var(--accent-dim);border-color:#00ffea4d;transform:translateY(-2px)}
.sym-dot{width:8px;height:8px;border-radius:50%;background:var(--accent);flex-shrink:0}
.sym-name{font-size:14px;color:var(--text);font-weight:600}
.no-results{text-align:center;padding:24px;color:var(--text-faint);font-style:italic}

.ind-item{display:flex;align-items:center;justify-content:space-between;padding:13px 14px;
  border-radius:10px;margin-bottom:6px;background:var(--bg-soft);border:1px solid var(--border-soft)}
.ind-info{display:flex;align-items:center;gap:10px}
.ind-badge{padding:3px 10px;border-radius:20px;font-size:12px;font-weight:700}
.ind-actions{display:flex;gap:8px}
.ind-btn{width:30px;height:30px;border-radius:8px;display:flex;align-items:center;
  justify-content:center;cursor:pointer;background:var(--panel);border:none;color:var(--text-dim);transition:.2s}
.ind-btn:hover{background:#1d2127;transform:scale(1.05)}
.ind-btn.on{background:var(--accent-dim);color:var(--accent)}
.ind-btn.off{background:rgba(224,49,43,.15);color:var(--down)}

.wp-dropzone{position:relative;border:2px dashed var(--border);border-radius:12px;
  min-height:120px;display:flex;align-items:center;justify-content:center;
  background:var(--bg-soft);cursor:pointer;transition:.2s;overflow:hidden;margin-top:6px}
.wp-dropzone:hover{border-color:var(--accent);background:#10141a}
.wp-dropzone.dragover{border-color:var(--accent);background:var(--accent-dim);box-shadow:0 0 0 3px var(--accent-dim)}
.wp-empty-state{display:flex;flex-direction:column;align-items:center;gap:8px;
  color:var(--text-faint);font-size:12px;text-align:center;padding:18px}
.wp-empty-ico{font-size:28px;opacity:.6}
.wp-preview-wrap{width:100%;height:140px;position:relative;overflow:hidden;background:#000;cursor:grab}
.wp-preview-wrap.panning{cursor:grabbing}
.wp-preview-wrap img{position:absolute;top:50%;left:50%;max-width:none;max-height:none;
  transform-origin:center center;pointer-events:none;user-select:none}
.wp-pan-hint{font-size:10px;color:var(--text-faint);margin-top:6px;text-align:center}
</style>
</head>
<body>
<div id="chart-container">
  <div id="wp-layer"></div>
  <canvas id="main-canvas"></canvas>
  <canvas id="price-canvas"></canvas>
  <canvas id="time-canvas"></canvas>
  <div id="corner"></div>
  <div id="watermark">RisKy-X</div>

  <div id="tools-panel">
    <button class="draw-tool-btn" data-tool="trend" title="Trend Line">
      <span class="dt-ico">／</span><span class="dt-label">Trend Line</span>
    </button>
    <button class="draw-tool-btn" data-tool="hline" title="Horizontal Line">
      <span class="dt-ico">─</span><span class="dt-label">Horizontal Line</span>
    </button>
    <button class="draw-tool-btn" data-tool="range" title="Price Range">
      <span class="dt-ico">↕</span><span class="dt-label">Price Range</span>
    </button>
    <button class="draw-tool-btn" data-tool="rect" title="Rectangle">
      <span class="dt-ico">▭</span><span class="dt-label">Rectangle</span>
    </button>
    <button class="draw-tool-btn" data-tool="fib" title="Fib Retracement">
      <span class="dt-ico">𝑭</span><span class="dt-label">Fib Retracement</span>
    </button>
    <div class="dt-sep"></div>
    <div class="dt-row">
      <span class="dt-row-label">Color</span>
      <input type="color" id="draw-color" value="#00ffea">
    </div>
    <button class="draw-tool-btn dt-danger" id="draw-clear" title="Remove all drawings">
      <span class="dt-ico">🗑</span><span class="dt-label">Remove All</span>
    </button>
  </div>

  <div id="topbar">
    <span class="tb-logo">RisKy-X</span>
    <span class="tb-badge">PREMIUM</span>
    <div class="tb-sep"></div>
    <span class="tb-asset" id="tb-asset">AUD/CAD (OTC)</span>
    <span class="tb-tf active" id="tb-tf">1m</span>
    <div class="tb-vsep"></div>
    <div class="tb-group">
      <button class="tb-icon-btn" id="tools-btn" title="Drawing tools"><span class="ico">✏️</span>Tools</button>
      <button class="tb-icon-btn" data-open="settings-modal" title="Candle type / colors"><span class="ico">📊</span>Type</button>
      <button class="tb-icon-btn" data-open="indicators-modal" title="Indicators"><span class="ico">⌁</span>Indicators</button>
      <button class="tb-icon-btn" id="replay-btn" title="Bar replay"><span class="ico">⟲</span>Replay</button>
      <button class="tb-icon-btn" data-open="tf-modal" title="Timeframes / Layouts"><span class="ico">▦</span>Layouts</button>
      <button class="tb-icon-btn" id="theme-toggle-btn" title="Toggle light / dark theme"><span class="ico" id="theme-toggle-ico">🌙</span>Theme</button>
    </div>
    <div class="spacer"></div>
    <span class="tb-fps" id="tb-fps">160 FPS</span>
    <button class="tb-btn" id="openMenuBtn">☰ Menu</button>
  </div>

  <div id="pairbar">
    <!-- pair tabs injected by JS -->
    <button class="pairbar-add" id="pairbar-add" title="Add pair">+</button>
  </div>

  <div id="tool-cluster">
    <button class="tc-btn" id="tc-zoom-in" title="Zoom in">+</button>
    <button class="tc-btn" id="tc-zoom-out" title="Zoom out">−</button>
    <div class="tc-sep"></div>
    <button class="tc-btn" id="tc-prev" title="Scroll back">‹</button>
    <button class="tc-btn" id="tc-next" title="Scroll forward">›</button>
    <button class="tc-btn" id="tc-reset" title="Reset view">↻</button>
    <div class="tc-sep"></div>
    <button class="tc-btn" id="tc-screenshot" title="Screenshot">📷</button>
    <button class="tc-btn" id="tc-download" title="Download image">⭳</button>
    <button class="tc-btn" id="tc-fullscreen" title="Fullscreen">⛶</button>
    <div class="tc-sep"></div>
    <button class="tc-btn" id="tc-theme" data-open="settings-modal" title="Theme colors"><span class="tc-color-dot"></span></button>
  </div>

  <div id="replay-bar">
    <button class="rp-btn" id="rp-step-back" title="Step back">⏮</button>
    <button class="rp-btn" id="rp-play" title="Play / Pause">▶</button>
    <button class="rp-btn" id="rp-step-fwd" title="Step forward">⏭</button>
    <span id="rp-speed">1x</span>
    <button class="rp-btn" id="rp-exit" title="Exit replay">✕</button>
  </div>

  <div id="dt-toolbar">
    <button class="dtb-btn dtb-drag" id="dtb-drag" title="Move">⠿</button>
    <div class="dtb-sep"></div>
    <div class="dtb-color-wrap" id="dtb-color-wrap" title="Color">
      <input type="color" id="dtb-color">
      <span class="dtb-color-swatch" id="dtb-color-swatch"></span>
    </div>
    <div class="dtb-style-wrap" id="dtb-style-wrap" title="Line style">
      <button class="dtb-btn" id="dtb-style-btn"><span class="dtb-style-line" id="dtb-style-preview"></span><span class="dtb-caret">▾</span></button>
      <div class="dtb-style-menu" id="dtb-style-menu">
        <div class="dtb-style-opt" data-style="solid"><span class="dtb-style-line solid"></span></div>
        <div class="dtb-style-opt" data-style="dashed"><span class="dtb-style-line dashed"></span></div>
        <div class="dtb-style-opt" data-style="dotted"><span class="dtb-style-line dotted"></span></div>
      </div>
    </div>
    <div class="dtb-sep"></div>
    <button class="dtb-btn" id="dtb-copy" title="Duplicate">⧉</button>
    <button class="dtb-btn" id="dtb-lock" title="Lock">🔓</button>
    <button class="dtb-btn dtb-danger" id="dtb-delete" title="Remove">🗑</button>
  </div>

  <div id="info-panel">
    <div class="info-header">
      <span class="i-sym" id="i-sym">—</span>
      <span class="i-tf" id="i-tf">—</span>
    </div>
    <div class="info-row"><span class="info-label">Date</span><span class="info-value" id="i-date">—</span></div>
    <div class="info-row"><span class="info-label">Change</span><span class="info-value" id="i-chg">—</span></div>
    <div class="ohlc-grid">
      <div class="ohlc-item"><div class="ohlc-label">O</div><div class="ohlc-value" id="i-o">—</div></div>
      <div class="ohlc-item"><div class="ohlc-label">H</div><div class="ohlc-value" id="i-h">—</div></div>
      <div class="ohlc-item"><div class="ohlc-label">L</div><div class="ohlc-value" id="i-l">—</div></div>
      <div class="ohlc-item"><div class="ohlc-label">C</div><div class="ohlc-value" id="i-c">—</div></div>
    </div>
  </div>

  <div id="loading">
    <div class="spinner"></div>
    <div style="color:#8888bb;font-size:13px">Loading RisKy-X Premium…</div>
  </div>

  <div class="price-line" id="price-line"></div>
  <div class="last-price-label" id="last-price-label">
    <span class="price">—</span><span class="timer">—:—</span>
  </div>

  <div id="menu-button">
    <div class="menu-lines"><span></span><span></span><span></span></div>
  </div>
</div>

<!-- MODALS -->
<div id="menu-modal" class="modal-overlay">
  <div class="modal-card">
    <div class="modal-header"><span class="modal-title">☰ Menu</span><button class="close-btn" data-close="menu-modal">×</button></div>
    <div class="modal-body">
      <div class="menu-item" data-open="indicators-modal"><div class="menu-icon">📈</div><span class="menu-text">Indicators</span></div>
      <div class="menu-item" data-open="settings-modal"><div class="menu-icon">⚙️</div><span class="menu-text">Theme & Wallpaper</span></div>
      <div class="menu-item" data-open="tf-modal"><div class="menu-icon">🕐</div><span class="menu-text">Timeframes</span></div>
      <div class="menu-item" data-open="symbols-modal"><div class="menu-icon">💱</div><span class="menu-text">Symbols</span></div>
    </div>
  </div>
</div>

<div id="indicators-modal" class="modal-overlay">
  <div class="modal-card">
    <div class="modal-header"><span class="modal-title">📈 Indicators</span><button class="close-btn" data-close="indicators-modal">×</button></div>
    <div class="modal-body" id="indicators-list"></div>
  </div>
</div>

<div id="ma-settings-modal" class="modal-overlay">
  <div class="modal-card">
    <div class="modal-header"><span class="modal-title">MA Settings</span><button class="close-btn" data-close="ma-settings-modal">×</button></div>
    <div class="modal-body">
      <div class="settings-group"><label class="settings-label">Period: <span id="ma-period-lbl">20</span></label>
        <input type="range" min="2" max="200" value="20" class="ctrl" id="ma-period-inp"
          oninput="document.getElementById('ma-period-lbl').textContent=this.value"></div>
      <div class="settings-group"><label class="settings-label">Color</label>
        <input type="color" class="ctrl" id="ma-color-inp" value="#00ffea" style="height:40px;padding:4px"></div>
      <button class="tf-btn active" style="width:100%;margin-top:10px" onclick="applyMASettings()">Apply</button>
    </div>
  </div>
</div>

<div id="bb-settings-modal" class="modal-overlay">
  <div class="modal-card">
    <div class="modal-header"><span class="modal-title">Bollinger Bands Settings</span><button class="close-btn" data-close="bb-settings-modal">×</button></div>
    <div class="modal-body">
      <div class="settings-group"><label class="settings-label">Period: <span id="bb-period-lbl">20</span></label>
        <input type="range" min="2" max="100" value="20" class="ctrl" id="bb-period-inp"
          oninput="document.getElementById('bb-period-lbl').textContent=this.value"></div>
      <div class="settings-group"><label class="settings-label">Std Dev Multiplier: <span id="bb-mult-lbl">2</span></label>
        <input type="range" min="0.5" max="4" step="0.1" value="2" class="ctrl" id="bb-mult-inp"
          oninput="document.getElementById('bb-mult-lbl').textContent=this.value"></div>
      <div class="settings-group"><label class="settings-label">Color</label>
        <input type="color" class="ctrl" id="bb-color-inp" value="#9d7fff" style="height:40px;padding:4px"></div>
      <button class="tf-btn active" style="width:100%;margin-top:10px" onclick="applyBBSettings()">Apply</button>
    </div>
  </div>
</div>

<div id="rsi-settings-modal" class="modal-overlay">
  <div class="modal-card">
    <div class="modal-header"><span class="modal-title">RSI Settings</span><button class="close-btn" data-close="rsi-settings-modal">×</button></div>
    <div class="modal-body">
      <div class="settings-group"><label class="settings-label">Period: <span id="rsi-period-lbl">14</span></label>
        <input type="range" min="2" max="50" value="14" class="ctrl" id="rsi-period-inp"
          oninput="document.getElementById('rsi-period-lbl').textContent=this.value"></div>
      <div class="settings-group"><label class="settings-label">Color</label>
        <input type="color" class="ctrl" id="rsi-color-inp" value="#ffd23f" style="height:40px;padding:4px"></div>
      <button class="tf-btn active" style="width:100%;margin-top:10px" onclick="applyRSISettings()">Apply</button>
    </div>
  </div>
</div>

<div id="macd-settings-modal" class="modal-overlay">
  <div class="modal-card">
    <div class="modal-header"><span class="modal-title">MACD Settings</span><button class="close-btn" data-close="macd-settings-modal">×</button></div>
    <div class="modal-body">
      <div class="settings-group"><label class="settings-label">Fast Period: <span id="macd-fast-lbl">12</span></label>
        <input type="range" min="2" max="50" value="12" class="ctrl" id="macd-fast-inp"
          oninput="document.getElementById('macd-fast-lbl').textContent=this.value"></div>
      <div class="settings-group"><label class="settings-label">Slow Period: <span id="macd-slow-lbl">26</span></label>
        <input type="range" min="2" max="100" value="26" class="ctrl" id="macd-slow-inp"
          oninput="document.getElementById('macd-slow-lbl').textContent=this.value"></div>
      <div class="settings-group"><label class="settings-label">Signal Period: <span id="macd-signal-lbl">9</span></label>
        <input type="range" min="2" max="50" value="9" class="ctrl" id="macd-signal-inp"
          oninput="document.getElementById('macd-signal-lbl').textContent=this.value"></div>
      <button class="tf-btn active" style="width:100%;margin-top:10px" onclick="applyMACDSettings()">Apply</button>
    </div>
  </div>
</div>

<div id="vol-settings-modal" class="modal-overlay">
  <div class="modal-card">
    <div class="modal-header"><span class="modal-title">Volume Settings</span><button class="close-btn" data-close="vol-settings-modal">×</button></div>
    <div class="modal-body">
      <div class="settings-group"><label class="settings-label">Panel Height: <span id="vol-height-lbl">16%</span></label>
        <input type="range" min="5" max="35" value="16" class="ctrl" id="vol-height-inp"
          oninput="document.getElementById('vol-height-lbl').textContent=this.value+'%'"></div>
      <button class="tf-btn active" style="width:100%;margin-top:10px" onclick="applyVolumeSettings()">Apply</button>
    </div>
  </div>
</div>

<div id="sw-settings-modal" class="modal-overlay">
  <div class="modal-card">
    <div class="modal-header"><span class="modal-title">🔄 Liquidity Sweep Settings</span><button class="close-btn" data-close="sw-settings-modal">×</button></div>
    <div class="modal-body">
      <div class="settings-group"><label class="settings-label">Swing Length: <span id="sw-swing-lbl">10</span></label>
        <input type="range" min="3" max="30" value="10" class="ctrl" id="sw-swing"
          oninput="document.getElementById('sw-swing-lbl').textContent=this.value"></div>
      <div class="settings-group"><label class="settings-label">Zone Depth (xATR): <span id="sw-pad-lbl">0.5</span></label>
        <input type="range" min="0.1" max="2" step="0.1" value="0.5" class="ctrl" id="sw-pad"
          oninput="document.getElementById('sw-pad-lbl').textContent=this.value"></div>
      <div class="settings-group"><label class="settings-label">Max Zones: <span id="sw-max-lbl">8</span></label>
        <input type="range" min="2" max="20" value="8" class="ctrl" id="sw-max"
          oninput="document.getElementById('sw-max-lbl').textContent=this.value"></div>
      <div class="settings-group"><label class="settings-label">Zone Expiry (bars): <span id="sw-expiry-lbl">300</span></label>
        <input type="range" min="20" max="500" value="300" class="ctrl" id="sw-expiry"
          oninput="document.getElementById('sw-expiry-lbl').textContent=this.value"></div>
      <div class="settings-group"><label class="settings-label">Min Zone Distance: <span id="sw-dist-lbl">1.5</span></label>
        <input type="range" min="0.5" max="5" step="0.1" value="1.5" class="ctrl" id="sw-dist"
          oninput="document.getElementById('sw-dist-lbl').textContent=this.value"></div>
      <div class="settings-group"><label class="settings-label">Reversal Window (bars): <span id="sw-bars-lbl">3</span></label>
        <input type="range" min="1" max="10" value="3" class="ctrl" id="sw-bars"
          oninput="document.getElementById('sw-bars-lbl').textContent=this.value"></div>
      <div class="settings-group" style="display:flex;align-items:center;gap:12px">
        <input type="checkbox" id="sw-vol">
        <label class="settings-label" style="margin:0">Volume Confirmation</label>
      </div>
      <div class="settings-group" style="display:flex;align-items:center;gap:12px">
        <input type="checkbox" id="sw-wick" checked>
        <label class="settings-label" style="margin:0">Rejection Wick</label>
      </div>

      <div class="dt-sep" style="margin:18px 0"></div>
      <label class="settings-label" style="margin-bottom:10px">🎨 Zone Colors</label>
      <div style="display:grid;grid-template-columns:1fr 1fr 1fr;gap:10px">
        <div class="settings-group" style="margin-bottom:0">
          <label class="settings-label" style="font-size:11px">Bull Zone</label>
          <input type="color" class="ctrl" id="sw-color-bull" value="#003cb4" style="height:38px;padding:4px">
        </div>
        <div class="settings-group" style="margin-bottom:0">
          <label class="settings-label" style="font-size:11px">Bear Zone</label>
          <input type="color" class="ctrl" id="sw-color-bear" value="#c82828" style="height:38px;padding:4px">
        </div>
        <div class="settings-group" style="margin-bottom:0">
          <label class="settings-label" style="font-size:11px">Signal / %</label>
          <input type="color" class="ctrl" id="sw-color-signal" value="#ff8c00" style="height:38px;padding:4px">
        </div>
      </div>

      <button class="tf-btn active" style="width:100%;margin-top:10px" onclick="applySweepSettings()">Apply</button>
    </div>
  </div>
</div>

<div id="smc-settings-modal" class="modal-overlay">
  <div class="modal-card">
    <div class="modal-header"><span class="modal-title">🧊 SMC 3D Order Blocks Settings</span><button class="close-btn" data-close="smc-settings-modal">×</button></div>
    <div class="modal-body">
      <div class="settings-group"><label class="settings-label">Swing Length: <span id="smc-swing-lbl">5</span></label>
        <input type="range" min="2" max="20" value="5" class="ctrl" id="smc-swing"
          oninput="document.getElementById('smc-swing-lbl').textContent=this.value"></div>
      <div class="settings-group"><label class="settings-label">Show Last (per side): <span id="smc-last-lbl">5</span></label>
        <input type="range" min="1" max="15" value="5" class="ctrl" id="smc-last"
          oninput="document.getElementById('smc-last-lbl').textContent=this.value"></div>
      <div class="settings-group"><label class="settings-label">Construction</label>
        <select class="ctrl" id="smc-ob-mode">
          <option value="length">Length (ATR-trimmed)</option>
          <option value="full">Full Candle Body</option>
        </select></div>
      <div class="settings-group"><label class="settings-label">Mitigation Method</label>
        <select class="ctrl" id="smc-mitigation">
          <option value="close">Close</option>
          <option value="wick">Wick</option>
          <option value="avg">Avg</option>
        </select></div>
      <div class="settings-group" style="display:flex;align-items:center;gap:12px">
        <input type="checkbox" id="smc-breakers">
        <label class="settings-label" style="margin:0">Show Mitigated (Breakers)</label>
      </div>
      <div class="settings-group" style="display:flex;align-items:center;gap:12px">
        <input type="checkbox" id="smc-overlap" checked>
        <label class="settings-label" style="margin:0">Hide Overlapping Blocks</label>
      </div>

      <div class="dt-sep" style="margin:18px 0"></div>
      <label class="settings-label" style="margin-bottom:10px">🧊 3D Style</label>
      <div class="settings-group" style="display:flex;align-items:center;gap:12px">
        <input type="checkbox" id="smc-3d-enabled" checked>
        <label class="settings-label" style="margin:0">Enable 3D Style</label>
      </div>
      <div class="settings-group"><label class="settings-label">3D Depth (bars): <span id="smc-depth-lbl">8</span></label>
        <input type="range" min="1" max="30" value="8" class="ctrl" id="smc-depth"
          oninput="document.getElementById('smc-depth-lbl').textContent=this.value"></div>
      <div class="settings-group"><label class="settings-label">3D Angle: <span id="smc-angle-lbl">70</span></label>
        <input type="range" min="30" max="89" value="70" class="ctrl" id="smc-angle"
          oninput="document.getElementById('smc-angle-lbl').textContent=this.value"></div>

      <div class="dt-sep" style="margin:18px 0"></div>
      <label class="settings-label" style="margin-bottom:10px">📐 Fair Value Gaps</label>
      <div class="settings-group" style="display:flex;align-items:center;gap:12px">
        <input type="checkbox" id="smc-fvg-enabled">
        <label class="settings-label" style="margin:0">Show FVG</label>
      </div>
      <div class="settings-group"><label class="settings-label">Show Last FVG: <span id="smc-fvg-last-lbl">5</span></label>
        <input type="range" min="1" max="15" value="5" class="ctrl" id="smc-fvg-last"
          oninput="document.getElementById('smc-fvg-last-lbl').textContent=this.value"></div>
      <div class="settings-group"><label class="settings-label">FVG Threshold (xATR): <span id="smc-fvg-thresh-lbl">0.0</span></label>
        <input type="range" min="0" max="2" step="0.1" value="0" class="ctrl" id="smc-fvg-thresh"
          oninput="document.getElementById('smc-fvg-thresh-lbl').textContent=this.value"></div>

      <div class="dt-sep" style="margin:18px 0"></div>
      <label class="settings-label" style="margin-bottom:10px">🎨 Colors</label>
      <div style="display:grid;grid-template-columns:1fr 1fr;gap:10px">
        <div class="settings-group" style="margin-bottom:0">
          <label class="settings-label" style="font-size:11px">Bull OB</label>
          <input type="color" class="ctrl" id="smc-color-bull" value="#089981" style="height:38px;padding:4px">
        </div>
        <div class="settings-group" style="margin-bottom:0">
          <label class="settings-label" style="font-size:11px">Bear OB</label>
          <input type="color" class="ctrl" id="smc-color-bear" value="#f23645" style="height:38px;padding:4px">
        </div>
        <div class="settings-group" style="margin-bottom:0">
          <label class="settings-label" style="font-size:11px">Bull FVG</label>
          <input type="color" class="ctrl" id="smc-color-fvg-bull" value="#089981" style="height:38px;padding:4px">
        </div>
        <div class="settings-group" style="margin-bottom:0">
          <label class="settings-label" style="font-size:11px">Bear FVG</label>
          <input type="color" class="ctrl" id="smc-color-fvg-bear" value="#f23645" style="height:38px;padding:4px">
        </div>
      </div>

      <button class="tf-btn active" style="width:100%;margin-top:10px" onclick="applySMCSettings()">Apply</button>
    </div>
  </div>
</div>

<div id="xray-settings-modal" class="modal-overlay">
  <div class="modal-card">
    <div class="modal-header"><span class="modal-title">👁 X-Ray Vision Settings</span><button class="close-btn" data-close="xray-settings-modal">×</button></div>
    <div class="modal-body">
      <div class="settings-group"><label class="settings-label">Trend Period (bars): <span id="xr-period-lbl">14</span></label>
        <input type="range" min="3" max="50" value="14" class="ctrl" id="xr-period"
          oninput="document.getElementById('xr-period-lbl').textContent=this.value"></div>
      <div class="settings-group"><label class="settings-label">Big Player Volume x: <span id="xr-mult-lbl">1.8</span></label>
        <input type="range" min="1.2" max="4" step="0.1" value="1.8" class="ctrl" id="xr-mult"
          oninput="document.getElementById('xr-mult-lbl').textContent=this.value"></div>

      <div class="dt-sep" style="margin:18px 0"></div>
      <label class="settings-label" style="margin-bottom:10px">🎨 Colors</label>
      <div style="display:grid;grid-template-columns:1fr 1fr 1fr;gap:10px">
        <div class="settings-group" style="margin-bottom:0">
          <label class="settings-label" style="font-size:11px">Buyers</label>
          <input type="color" class="ctrl" id="xr-color-buy" value="#00c853" style="height:38px;padding:4px">
        </div>
        <div class="settings-group" style="margin-bottom:0">
          <label class="settings-label" style="font-size:11px">Sellers</label>
          <input type="color" class="ctrl" id="xr-color-sell" value="#ff3b30" style="height:38px;padding:4px">
        </div>
        <div class="settings-group" style="margin-bottom:0">
          <label class="settings-label" style="font-size:11px">Big Player Zone</label>
          <input type="color" class="ctrl" id="xr-color-zone" value="#ffd700" style="height:38px;padding:4px">
        </div>
      </div>

      <button class="tf-btn active" style="width:100%;margin-top:10px" onclick="applyXRaySettings()">Apply</button>
    </div>
  </div>
</div>

<div id="footprint-settings-modal" class="modal-overlay">
  <div class="modal-card">
    <div class="modal-header"><span class="modal-title">🧱 Volume Footprint Settings</span><button class="close-btn" data-close="footprint-settings-modal">×</button></div>
    <div class="modal-body">
      <div class="settings-group" style="font-size:12px;color:#7a8290;line-height:1.5;margin-bottom:14px">
        Splits each candle into price rows and shows buy vs sell tick counts per row (uptick = buyer, downtick = seller).
        Only candles formed since the app started streaming carry this data — historical bars have no tick-level detail.
        Zoom in until candles are wide enough to see it.
      </div>
      <div class="settings-group"><label class="settings-label">Rows per Candle: <span id="fp-rows-lbl">10</span></label>
        <input type="range" min="3" max="20" value="10" class="ctrl" id="fp-rows"
          oninput="document.getElementById('fp-rows-lbl').textContent=this.value"></div>
      <div class="settings-group"><label class="settings-label">Min Candle Width (px): <span id="fp-minw-lbl">30</span></label>
        <input type="range" min="15" max="100" value="30" class="ctrl" id="fp-minw"
          oninput="document.getElementById('fp-minw-lbl').textContent=this.value"></div>

      <div class="dt-sep" style="margin:18px 0"></div>
      <label class="settings-label" style="margin-bottom:10px">🎨 Colors</label>
      <div style="display:grid;grid-template-columns:1fr 1fr;gap:10px">
        <div class="settings-group" style="margin-bottom:0">
          <label class="settings-label" style="font-size:11px">Buyers</label>
          <input type="color" class="ctrl" id="fp-color-buy" value="#00c853" style="height:38px;padding:4px">
        </div>
        <div class="settings-group" style="margin-bottom:0">
          <label class="settings-label" style="font-size:11px">Sellers</label>
          <input type="color" class="ctrl" id="fp-color-sell" value="#ff3b30" style="height:38px;padding:4px">
        </div>
      </div>

      <button class="tf-btn active" style="width:100%;margin-top:10px" onclick="applyFootprintSettings()">Apply</button>
    </div>
  </div>
</div>

<div id="settings-modal" class="modal-overlay">
  <div class="modal-card">
    <div class="modal-header"><span class="modal-title">⚙️ Theme & Wallpaper</span><button class="close-btn" data-close="settings-modal">×</button></div>
    <div class="modal-body">
      <div class="settings-group"><label class="settings-label">Chart Type</label>
        <select class="ctrl" id="chart-type-inp" onchange="CFG.chartType=this.value; chart.dirty=true;">
          <option value="candles">Candlesticks</option>
          <option value="heikin">Heikin-Ashi</option>
          <option value="line">Line</option>
          <option value="area">Area</option>
        </select>
      </div>
      <div class="settings-group"><label class="settings-label">Bull Body</label><input type="color" class="ctrl" id="c-up" value="#7ea816" style="height:40px;padding:4px"></div>
      <div class="settings-group"><label class="settings-label">Bear Body</label><input type="color" class="ctrl" id="c-down" value="#e0312b" style="height:40px;padding:4px"></div>
      <div class="settings-group"><label class="settings-label">Chart Background</label><input type="color" class="ctrl" id="c-bg" value="#0b0d10" style="height:40px;padding:4px"></div>
      <button class="tf-btn active" style="width:100%;margin-top:10px" onclick="applyCandleColors()">Apply Colors</button>

      <div class="dt-sep" style="margin:18px 0"></div>

      <div class="settings-group">
        <label class="settings-label">🖼️ Chart Wallpaper</label>
        <div id="wp-dropzone" class="wp-dropzone">
          <div id="wp-preview-wrap" class="wp-preview-wrap" style="display:none">
            <img id="wp-preview" alt="Wallpaper preview">
          </div>
          <div id="wp-empty-state" class="wp-empty-state">
            <span class="wp-empty-ico">📷</span>
            <span>Drag & drop an image here<br>or click to browse</span>
          </div>
        </div>
        <input type="file" id="wp-file-input" accept="image/png,image/jpeg,image/webp,image/gif" style="display:none">
      </div>

      <div class="settings-group" id="wp-controls" style="display:none">
        <label class="settings-label">Opacity: <span id="wp-opacity-lbl">35%</span></label>
        <input type="range" min="0" max="100" value="35" class="ctrl" id="wp-opacity"
          oninput="document.getElementById('wp-opacity-lbl').textContent=this.value+'%'; previewWallpaperLive();">
      </div>
      <div class="settings-group" id="wp-blur-group" style="display:none">
        <label class="settings-label">Blur: <span id="wp-blur-lbl">0px</span></label>
        <input type="range" min="0" max="20" value="0" class="ctrl" id="wp-blur"
          oninput="document.getElementById('wp-blur-lbl').textContent=this.value+'px'; previewWallpaperLive();">
      </div>
      <div class="settings-group" id="wp-zoom-group" style="display:none">
        <label class="settings-label">Zoom: <span id="wp-zoom-lbl">100%</span></label>
        <div style="display:flex;align-items:center;gap:8px">
          <button class="tc-btn" id="wp-zoom-out-btn" type="button" style="background:var(--bg-soft);border:1px solid var(--border)" title="Zoom out">−</button>
          <input type="range" min="50" max="400" value="100" step="1" class="ctrl" id="wp-zoom" style="flex:1"
            oninput="document.getElementById('wp-zoom-lbl').textContent=this.value+'%'; previewWallpaperLive();">
          <button class="tc-btn" id="wp-zoom-in-btn" type="button" style="background:var(--bg-soft);border:1px solid var(--border)" title="Zoom in">+</button>
          <button class="tc-btn" id="wp-zoom-reset-btn" type="button" style="background:var(--bg-soft);border:1px solid var(--border);width:auto;padding:0 8px;font-size:10px" title="Reset zoom & position">Reset</button>
        </div>
        <div class="wp-pan-hint" id="wp-pan-hint">🖱️ Drag the preview above to reposition</div>
      </div>
      <div class="settings-group" id="wp-fit-group" style="display:none">
        <label class="settings-label">Fit</label>
        <select class="ctrl" id="wp-fit" onchange="previewWallpaperLive()">
          <option value="cover">Cover (fill, crop edges)</option>
          <option value="contain">Contain (fit inside, no crop)</option>
          <option value="stretch">Stretch (fill exactly)</option>
          <option value="tile">Tile (repeat pattern)</option>
        </select>
      </div>

      <div style="display:flex;gap:8px;margin-top:8px">
        <button class="tf-btn active" style="flex:1" onclick="applyWallpaper()">Apply Wallpaper</button>
        <button class="tf-btn" id="wp-remove-btn" style="flex:1;display:none" onclick="removeWallpaper()">Remove</button>
      </div>
    </div>
  </div>
</div>

<div id="tf-modal" class="modal-overlay">
  <div class="modal-card">
    <div class="modal-header"><span class="modal-title">🕐 Timeframes</span><button class="close-btn" data-close="tf-modal">×</button></div>
    <div class="modal-body"><div class="tf-grid" id="tf-grid"></div></div>
  </div>
</div>

<div id="symbols-modal" class="modal-overlay">
  <div class="modal-card">
    <div class="modal-header"><span class="modal-title">💱 Symbols</span><button class="close-btn" data-close="symbols-modal">×</button></div>
    <div class="modal-body">
      <div class="search-wrap">
        <span class="search-ico">🔍</span>
        <input type="text" class="search-input" id="sym-search" placeholder="Search symbol…">
      </div>
      <div id="sym-list"></div>
    </div>
  </div>
</div>

<script>
// ═══════════════════════════════════════════════
//  GLOBALS
// ═══════════════════════════════════════════════
const PRICE_DECIMALS = 5;
const TIMEFRAMES_MAP = {
  "5s":5,"10s":10,"15s":15,"30s":30,
  "1m":60,"2m":120,"3m":180,"5m":300,
  "10m":600,"15m":900,"30m":1800,"1h":3600,"4h":14400
};

let currentAsset     = "AUD/CAD (OTC)";
let currentTimeframe = "1m";
let tfSeconds        = 60;
let serverOffset     = 0;
let allCategories    = null;
let needsReset       = true;

// Vertical offset for chart canvases: 38px topbar + 36px Quotex-style pair-tabs strip
const PAIRBAR_OFFSET = 74;

// Open pair tabs shown in the top strip (Quotex-style instant-switch tabs)
let openPairs = [currentAsset];
// The pair we most recently asked the backend to switch to. Used to discard a
// late updateChart payload that's for a pair we've already switched away from
// (e.g. rapid tab clicks racing each other).
let pendingAsset = currentAsset;

// ═══════════════════════════════════════════════
//  CONFIG
// ═══════════════════════════════════════════════
const CFG = {
  barSpacing: 8, minBar: 2, maxBar: 50,
  chartType: 'candles', // candles | line | area | heikin
  colors: { bg:'#0b0d10', grid:'#1b1e23', up:'#7ea816', down:'#e0312b',
            text:'#4b515c', textBright:'#7a8290', crosshair:'rgba(0,255,234,.5)' },
  ma: { enabled:false, period:20, color:'#00ffea' },
  bb: { enabled:false, period:20, mult:2, color:'#9d7fff' },
  volume: { enabled:false, upColor:'rgba(126,168,22,.55)', downColor:'rgba(224,49,43,.55)', heightPct:0.16 },
  rsi: { enabled:false, period:14, color:'#ffd23f', heightPct:0.16 },
  macd: { enabled:false, fast:12, slow:26, signal:9, lineColor:'#00b4ff', signalColor:'#ff6b6b',
          histUpColor:'#7ea816', histDownColor:'#e0312b', heightPct:0.16 },
  sweep: { enabled:false, bullColor:'#003cb4', bearColor:'#c82828', signalColor:'#ff8c00' },
  smc: { enabled:false, ob3dEnabled:true, ob3dDepth:8, ob3dAngle:70, bullColor:'#089981', bearColor:'#f23645', fvgBullColor:'#089981', fvgBearColor:'#f23645' },
  xray: { enabled:true, buyColor:'#00c853', sellColor:'#ff3b30', zoneColor:'#ffd700' },
  footprint: { enabled:false, rows:10, minBarWidth:30, buyColor:'#00c853', sellColor:'#ff3b30' },
  draw: { color:'#00ffea', lineStyle:'solid' }
};

// ═══════════════════════════════════════════════
//  THEME  (light / dark, persisted in localStorage)
// ═══════════════════════════════════════════════
const THEME_PALETTES = {
  dark:  { bg:'#0b0d10', grid:'#1b1e23', text:'#4b515c', textBright:'#7a8290', crosshair:'rgba(0,255,234,.5)' },
  light: { bg:'#f4f6f8', grid:'#d5dae0', text:'#8a93a0', textBright:'#5b6572', crosshair:'rgba(8,145,178,.5)' }
};
function applyTheme(theme){
  theme = (theme==='light') ? 'light' : 'dark';
  document.documentElement.dataset.theme = theme;
  Object.assign(CFG.colors, THEME_PALETTES[theme]);
  const icoEl = document.getElementById('theme-toggle-ico');
  if(icoEl) icoEl.textContent = theme==='light' ? '☀️' : '🌙';
  // `chart` isn't constructed yet on the very first call (this runs at script
  // load, before `const chart = new RiskyXChart()` further down) — the TDZ
  // reference throws, which try/catch swallows harmlessly.
  try{ chart.dirty = true; }catch(e){}
  try{ localStorage.setItem('riskyx_theme', theme); }catch(e){}
}
(function(){
  let saved = 'dark';
  try{ saved = localStorage.getItem('riskyx_theme') || 'dark'; }catch(e){}
  applyTheme(saved);
})();

// Price alerts: horizontal lines the user can drop on the price axis. Each entry
// is { id, price, color, fired }. `fired` flips true once price crosses it so we
// only toast once per cross instead of spamming every tick.
const PRICE_ALERTS = [];

const LIQUIDITY_SETTINGS = {
  enabled: false,
  swing_len: 10,
  zone_pad: 0.5,
  max_zones: 8,
  zone_expiry: 300,
  min_dist: 1.5,
  sweep_bars: 3,
  filt_vol: false,
  vol_mult: 1.0,
  filt_wick: true,
};

const SMC_SETTINGS = {
  enabled: false,
  swing_len: 5,
  ob_mode: 'length',
  ob_last: 5,
  mitigation: 'close',
  show_breakers: false,
  overlap_filter: true,
  fvg_enabled: false,
  fvg_last: 5,
  fvg_threshold: 0.0,
  fvg_mitigation: 'close',
  fvg_breakers: false,
  ob3d_enabled: true,
  ob3d_depth: 8,
  ob3d_angle: 70,
};

const XRAY_SETTINGS = {
  enabled: true,
  trend_period: 14,
  big_player_mult: 1.8,
  buy_color: '#00c853',
  sell_color: '#ff3b30',
  zone_color: '#ffd700',
};

const FOOTPRINT_SETTINGS = {
  enabled: false,
  rows: 10,
  min_bar_width: 30,
  buy_color: '#00c853',
  sell_color: '#ff3b30',
};

// ═══════════════════════════════════════════════
//  WALLPAPER STATE  (persisted via Python/eel)
// ═══════════════════════════════════════════════
const WALLPAPER = {
  active:  false,
  dataUrl: '',
  opacity: 0.35,
  blur:    0,
  fit:     'cover',
  zoom:    1.0,   // 1.0 = 100%, range 0.5–4.0
  panX:    0,     // pan offset in % of layer width, -50..50
  panY:    0,     // pan offset in % of layer height, -50..50
  pendingDataUrl: null,   // staged upload not yet applied/saved
};

// ═══════════════════════════════════════════════
//  TIME & PRICE SCALES
// ═══════════════════════════════════════════════
class TimeScale {
  constructor(){ this.spacing=CFG.barSpacing; this.offset=0; this.data=[]; }
  setData(d){ this.data=d; }
  idxToX(i){ return this.offset+i*this.spacing; }
  xToIdx(x){ return (x-this.offset)/this.spacing; }
  visible(w){ return { start:Math.max(0,Math.floor(this.xToIdx(0))), end:Math.min(this.data.length-1,Math.ceil(this.xToIdx(w))) }; }
  scroll(dx){ this.offset+=dx; }
  zoom(f,cx,w){ const oi=this.xToIdx(cx); this.spacing=Math.max(CFG.minBar,Math.min(CFG.maxBar,this.spacing*f)); this.offset=cx-oi*this.spacing; }
}
class PriceScale {
  constructor(){ this.min=0; this.max=1; this.tmin=0; this.tmax=1; }
  calc(candles,s,e){
    let mn=Infinity,mx=-Infinity;
    s=Math.max(0,s); e=Math.min(candles.length-1,e);
    for(let i=s;i<=e;i++){ if(candles[i]){ mn=Math.min(mn,candles[i].low); mx=Math.max(mx,candles[i].high); } }
    if(mn===Infinity){mn=0;mx=1;}
    // Floor the spread relative to the price level itself, not a fixed tiny constant —
    // a single flat tick (high===low, e.g. right when a new candle opens) would otherwise
    // collapse min/max to nearly the same value and the axis would show repeated/illegible
    // labels. 0.05% of the price level gives a sane minimum visual range to scale against.
    const levelFloor = Math.max(Math.abs(mx), Math.abs(mn), 1) * 0.0005;
    const rng=Math.max(mx-mn, levelFloor, 0.00001)*0.12;
    this.tmin=mn-rng; this.tmax=mx+rng;
    // initialize smoothing targets on first calc
    if(this.min===0&&this.max===1){ this.min=this.tmin; this.max=this.tmax; }
  }
  // Smoothly interpolate current bounds toward target bounds for fluid auto-scale motion.
  // Stops once close enough to the target (relative to the price range) so min/max
  // actually settle to a fixed value instead of drifting by a tiny floating-point
  // amount forever — that perpetual sub-pixel drift was the cause of a constant
  // low-level jitter on anything drawn via toY() (order blocks, sweep zones, etc),
  // which reads as a faint "blinking" even though the underlying data never changed.
  smooth(factor){
    const rng = Math.max(this.tmax-this.tmin, 0.00001);
    const settleThreshold = rng * 0.0005; // snap once within 0.05% of the target range
    if(Math.abs(this.tmin-this.min) < settleThreshold && Math.abs(this.tmax-this.max) < settleThreshold){
      this.min = this.tmin; this.max = this.tmax;
      return;
    }
    this.min += (this.tmin-this.min)*factor;
    this.max += (this.tmax-this.max)*factor;
  }
  toY(p,h){ return h-((p-this.min)/(this.max-this.min))*h; }
  fromY(y,h){ return this.min+((h-y)/h)*(this.max-this.min); }
}

// ═══════════════════════════════════════════════
//  LIQUIDITY SWEEP RENDERER (WITH ZONE PERCENTAGES - NO DOTS)
// ═══════════════════════════════════════════════
class LiquiditySweepRenderer {
  constructor() {
    this.zones = [];
    this.signals = [];
    this.stats = { bull_sweeps: 0, bear_sweeps: 0, active_zones: 0 };
  }
  
  update(data) {
    if (data && data.sweep_zones) this.zones = data.sweep_zones || [];
    if (data && data.sweep_signals) this.signals = data.sweep_signals || [];
    if (data && data.sweep_stats) this.stats = data.sweep_stats || { bull_sweeps: 0, bear_sweeps: 0, active_zones: 0 };
  }

  // Converts a '#rrggbb' hex color to an 'rgba(r,g,b,a)' string for zone fills
  static hexToRgba(hex, alpha) {
    const h = (hex || '#888888').replace('#', '');
    const r = parseInt(h.substring(0, 2), 16) || 0;
    const g = parseInt(h.substring(2, 4), 16) || 0;
    const b = parseInt(h.substring(4, 6), 16) || 0;
    return `rgba(${r}, ${g}, ${b}, ${alpha})`;
  }
  
  draw(ctx, ts, ps, w, h) {
    if (!CFG.sweep.enabled) return;
    if (!this.zones || this.zones.length === 0) return;

    const bullHex   = CFG.sweep.bullColor   || '#003cb4';
    const bearHex   = CFG.sweep.bearColor   || '#c82828';
    const signalHex = CFG.sweep.signalColor || '#ff8c00';
    
    this.zones.forEach(z => {
      if (!z.active) return;
      
      const xLeft = ts.idxToX(z.startBar);
      const xRight = ts.idxToX(Math.min(z.rightEdge || z.startBar + 50, ts.data.length - 1));
      const yTop = ps.toY(z.top, h);
      const yBot = ps.toY(z.bot, h);
      
      if (xRight < 0 || xLeft > w) return;
      
      const fillColor = z.state === 'activated' 
        ? LiquiditySweepRenderer.hexToRgba(signalHex, 0.20)
        : LiquiditySweepRenderer.hexToRgba(z.isBull ? bullHex : bearHex, 0.15);
      
      ctx.fillStyle = fillColor;
      ctx.fillRect(xLeft, yTop, xRight - xLeft, yBot - yTop);
      
      ctx.strokeStyle = z.isBull ? bullHex : bearHex;
      ctx.lineWidth = 1;
      ctx.strokeRect(xLeft, yTop, xRight - xLeft, yBot - yTop);
      
      // ✅ Show zone percentage labels (no dots)
      const total = z.touchBull + z.touchBear;
      const buyPct = total > 0 ? Math.round((z.touchBull / total) * 100) : 50;
      
      ctx.font = '9px sans-serif';
      ctx.fillStyle = signalHex;
      ctx.textBaseline = 'middle';
      ctx.textAlign = 'left';
      const labelX = xRight + 4;
      const labelY = (yTop + yBot) / 2;
      ctx.fillText('▲ ' + buyPct + '%', labelX, labelY - 6);
      ctx.fillText('▼ ' + (100 - buyPct) + '%', labelX, labelY + 6);
    });
  }
  
  drawDashboard(ctx, w, h) {
    if (!CFG.sweep.enabled || !this.stats) return;
    
    const padding = 8;
    const rowH = 16;
    const rows = [
      ['Sweep Bull', String(this.stats.bull_sweeps || 0), '#00ffea'],
      ['Sweep Bear', String(this.stats.bear_sweeps || 0), '#ff00aa'],
      ['Active Zones', String(this.stats.active_zones || 0), '#ffaa00'],
    ];
    const tableW = 130;
    const tableH = rowH * (rows.length + 1) + padding;
    const x0 = w - tableW - 10;
    const y0 = 10;
    
    ctx.fillStyle = 'rgba(10, 0, 16, 0.92)';
    ctx.fillRect(x0, y0, tableW, tableH);
    ctx.strokeStyle = 'rgba(123, 0, 255, 0.3)';
    ctx.lineWidth = 1;
    ctx.strokeRect(x0, y0, tableW, tableH);
    
    ctx.font = 'bold 10px sans-serif';
    ctx.fillStyle = '#ffaa00';
    ctx.textBaseline = 'middle';
    ctx.textAlign = 'left';
    ctx.fillText('🔄 Sweep', x0 + padding, y0 + padding + rowH / 2);
    
    ctx.font = '10px sans-serif';
    rows.forEach(([label, value, color], idx) => {
      const y = y0 + padding + rowH * (idx + 1) + rowH / 2;
      ctx.fillStyle = '#8888bb';
      ctx.textAlign = 'left';
      ctx.fillText(label, x0 + padding, y);
      ctx.fillStyle = color;
      ctx.textAlign = 'right';
      ctx.fillText(value, x0 + tableW - padding, y);
    });
    ctx.textAlign = 'left';
  }
}

// ═══════════════════════════════════════════════
//  SMC 3D ORDER BLOCK RENDERER
// ═══════════════════════════════════════════════
class SMC3DRenderer {
  constructor() {
    this.obs  = { bull: [], bear: [] };
    this.fvgs = { bull: [], bear: [] };
    this.stats = {};
  }

  update(data) {
    if (data && data.smc_obs) this.obs = data.smc_obs;
    if (data && data.smc_fvgs) this.fvgs = data.smc_fvgs;
    if (data && data.smc_stats) this.stats = data.smc_stats || {};
  }

  static hexToRgba(hex, alpha) {
    const h = (hex || '#888888').replace('#', '');
    const r = parseInt(h.substring(0, 2), 16) || 0;
    const g = parseInt(h.substring(2, 4), 16) || 0;
    const b = parseInt(h.substring(4, 6), 16) || 0;
    return `rgba(${r}, ${g}, ${b}, ${alpha})`;
  }

  _drawOB(ctx, ts, ps, ob, isBull, w, h) {
    const xLeft  = ts.idxToX(ob.loc);
    const xRight = ts.idxToX(ob.rightIdx);
    if (xRight < 0 || xLeft > w) return;
    const yTop = ps.toY(ob.top, h);
    const yBot = ps.toY(ob.btm, h);
    const boxH = Math.max(2, yBot - yTop);
    const base = isBull ? CFG.smc.bullColor : CFG.smc.bearColor;

    // Front face
    ctx.fillStyle = SMC3DRenderer.hexToRgba(base, ob.mitigated ? 0.08 : 0.22);
    ctx.fillRect(xLeft, yTop, xRight - xLeft, boxH);
    ctx.strokeStyle = SMC3DRenderer.hexToRgba(base, ob.mitigated ? 0.25 : 0.55);
    ctx.lineWidth = 1;
    ctx.strokeRect(xLeft, yTop, xRight - xLeft, boxH);

    if (CFG.smc.ob3dEnabled && !ob.mitigated) {
      const depthPx = ts.spacing * CFG.smc.ob3dDepth;
      const angleR  = CFG.smc.ob3dAngle * Math.PI / 180;
      const topH    = Math.min(boxH * 0.45, boxH * Math.tan(Math.PI / 2 - angleR) * 0.6);

      // Top face (parallelogram)
      ctx.beginPath();
      ctx.moveTo(xLeft, yTop);
      ctx.lineTo(xRight, yTop);
      ctx.lineTo(xRight + depthPx, yTop - topH);
      ctx.lineTo(xLeft + depthPx, yTop - topH);
      ctx.closePath();
      ctx.fillStyle = SMC3DRenderer.hexToRgba(base, 0.35);
      ctx.fill();
      ctx.stroke();

      // Side face (right edge)
      ctx.beginPath();
      ctx.moveTo(xRight, yTop);
      ctx.lineTo(xRight + depthPx, yTop - topH);
      ctx.lineTo(xRight + depthPx, yBot - topH);
      ctx.lineTo(xRight, yBot);
      ctx.closePath();
      ctx.fillStyle = SMC3DRenderer.hexToRgba(base, 0.16);
      ctx.fill();
      ctx.stroke();
    }

    // Mid-line + volume % label
    const yAvg = ps.toY(ob.avg, h);
    ctx.beginPath();
    ctx.moveTo(xLeft, yAvg);
    ctx.lineTo(xRight, yAvg);
    ctx.strokeStyle = SMC3DRenderer.hexToRgba(base, 0.5);
    ctx.setLineDash([4, 3]);
    ctx.stroke();
    ctx.setLineDash([]);

    if (!ob.mitigated) {
      ctx.font = '9px sans-serif';
      ctx.textBaseline = 'middle';
      const maxLabelW = 58; // worst case "▼ 100%" at this font size
      const depthOffset = CFG.smc.ob3dEnabled ? ts.spacing * CFG.smc.ob3dDepth : 0;
      let labelX = xRight + depthOffset + 4;
      let align = 'left';
      // Keep the label on-canvas: if it would run off the right edge, anchor
      // it to the right edge instead of letting it draw past it (where it's
      // silently clipped and invisible).
      if (labelX + maxLabelW > w) {
        labelX = w - 4;
        align = 'right';
      }
      ctx.textAlign = align;
      const buyPct = ob.buyPct ?? 50;
      const sellPct = ob.sellPct ?? 50;
      ctx.fillStyle = '#7ea816';
      ctx.fillText('▲ ' + buyPct + '%', labelX, yAvg - 6);
      ctx.fillStyle = '#e0312b';
      ctx.fillText('▼ ' + sellPct + '%', labelX, yAvg + 6);
      ctx.textAlign = 'left';
    }
  }

  _drawFVG(ctx, ts, ps, fvg, isBull, w, h) {
    const xLeft  = ts.idxToX(fvg.loc);
    const xRight = ts.idxToX(fvg.rightIdx);
    if (xRight < 0 || xLeft > w) return;
    const yTop = ps.toY(fvg.top, h);
    const yBot = ps.toY(fvg.btm, h);
    const base = isBull ? CFG.smc.fvgBullColor : CFG.smc.fvgBearColor;
    ctx.fillStyle = SMC3DRenderer.hexToRgba(base, fvg.mitigated ? 0.05 : 0.18);
    ctx.fillRect(xLeft, yTop, xRight - xLeft, yBot - yTop);
    ctx.strokeStyle = SMC3DRenderer.hexToRgba(base, fvg.mitigated ? 0.15 : 0.4);
    ctx.lineWidth = 1;
    ctx.strokeRect(xLeft, yTop, xRight - xLeft, yBot - yTop);
  }

  draw(ctx, ts, ps, w, h) {
    if (!CFG.smc.enabled) return;
    (this.obs.bull || []).forEach(ob => this._drawOB(ctx, ts, ps, ob, true, w, h));
    (this.obs.bear || []).forEach(ob => this._drawOB(ctx, ts, ps, ob, false, w, h));
    if (SMC_SETTINGS.fvg_enabled) {
      (this.fvgs.bull || []).forEach(f => this._drawFVG(ctx, ts, ps, f, true, w, h));
      (this.fvgs.bear || []).forEach(f => this._drawFVG(ctx, ts, ps, f, false, w, h));
    }
  }
}

// ═══════════════════════════════════════════════
//  X-RAY VISION  (per-candle buy/sell pressure -- how much of the bar's range
//  settled toward the high vs the low -- plus a trend-strength badge and
//  big-player/high-demand zones)
// ═══════════════════════════════════════════════
class XRayRenderer {
  constructor(){
    this.perCandle = [];
    this.trend = { score: 0, label: 'Neutral' };
    this.zones = [];
  }
  update(data){
    const x = (data && data.xray) || {};
    this.perCandle = x.per_candle || [];
    this.trend = x.trend || { score: 0, label: 'Neutral' };
    this.zones = x.zones || [];
  }
  draw(ctx, ts, ps, candles, w, h){
    if(!CFG.xray.enabled || !this.perCandle.length) return;
    const vis = ts.visible(w);
    const zoneMap = new Map(this.zones.map(z => [z.loc, z]));
    // Labels only once bars are wide enough on screen to hold them legibly.
    const showLabels = ts.spacing >= 13;

    ctx.save();
    for(let i = vis.start; i <= vis.end; i++){
      const p = this.perCandle[i]; if(!p) continue;
      const c = candles && candles[i]; if(!c) continue;
      const x = ts.idxToX(i);
      if(x < -ts.spacing || x > w + ts.spacing) continue;

      const boxW = Math.max(3, ts.spacing * 0.82);
      const yHigh = ps.toY(c.high, h);
      const yLow  = ps.toY(c.low, h);
      const range = yLow - yHigh;
      if(range <= 0) continue;

      const buyPct   = p.buyPct;
      const strength = Math.abs(buyPct - 50);           // 0..50
      const dominant = buyPct >= 50 ? 'buy' : 'sell';
      const domColor = dominant === 'buy' ? CFG.xray.buyColor : CFG.xray.sellColor;
      const bandAlpha = 0.09 + (strength / 50) * 0.24;    // 0.09 .. 0.33

      // Split point between the buy band (top, toward the high) and the
      // sell band (bottom, toward the low) -- literally x-raying the bar to
      // show how much of its range closed on each side.
      const splitY = yHigh + range * (1 - buyPct / 100);

      ctx.fillStyle = SMC3DRenderer.hexToRgba(CFG.xray.buyColor, bandAlpha);
      ctx.fillRect(x - boxW / 2, yHigh, boxW, Math.max(0, splitY - yHigh));
      ctx.fillStyle = SMC3DRenderer.hexToRgba(CFG.xray.sellColor, bandAlpha);
      ctx.fillRect(x - boxW / 2, splitY, boxW, Math.max(0, yLow - splitY));

      ctx.strokeStyle = SMC3DRenderer.hexToRgba(domColor, 0.28 + (strength / 50) * 0.4);
      ctx.lineWidth = strength >= 30 ? 1.6 : 1;
      ctx.strokeRect(x - boxW / 2, yHigh, boxW, range);

      if(showLabels && strength >= 18){
        ctx.font = 'bold 9px monospace';
        ctx.textAlign = 'center';
        const label = (dominant === 'buy' ? 'B ' : 'S ') + Math.round(Math.max(buyPct, 100 - buyPct)) + '%';
        const labelY = dominant === 'buy' ? yHigh - 5 : yLow + 11;
        ctx.fillStyle = 'rgba(8,10,14,0.7)';
        const tw = ctx.measureText(label).width + 6;
        ctx.fillRect(x - tw / 2, labelY - 8, tw, 11);
        ctx.fillStyle = domColor;
        ctx.fillText(label, x, labelY);
        ctx.textAlign = 'left';
      }

      const zone = zoneMap.get(i);
      if(zone){
        ctx.fillStyle = CFG.xray.zoneColor;
        ctx.beginPath();
        ctx.arc(x, yHigh - 8, 3, 0, Math.PI * 2);
        ctx.fill();
        // High-demand zone glow around the whole box
        ctx.strokeStyle = CFG.xray.zoneColor;
        ctx.lineWidth = 1.4;
        ctx.strokeRect(x - boxW / 2 - 2, yHigh - 2, boxW + 4, range + 4);
      }
    }
    ctx.restore();
    this._drawTrendBadge(ctx, w);
  }
  _drawTrendBadge(ctx, w){
    const t = this.trend;
    const buyPct = Math.round(50 + t.score / 2);
    const sellPct = 100 - buyPct;
    const label = `\u{1F441} X-RAY  ${t.label}  (B ${buyPct}% / S ${sellPct}%)`;
    ctx.save();
    ctx.font = 'bold 11px monospace';
    const tw = ctx.measureText(label).width + 16;
    const x = w - tw - 10, y = 8;
    ctx.fillStyle = 'rgba(8,10,14,0.78)';
    ctx.fillRect(x, y, tw, 20);
    ctx.strokeStyle = t.score >= 20 ? CFG.xray.buyColor : (t.score <= -20 ? CFG.xray.sellColor : '#7a8290');
    ctx.lineWidth = 1;
    ctx.strokeRect(x + 0.5, y + 0.5, tw - 1, 19);
    ctx.fillStyle = '#e8ebf0';
    ctx.textBaseline = 'middle';
    ctx.textAlign = 'left';
    ctx.fillText(label, x + 8, y + 11);
    ctx.restore();
  }
}

// ═══════════════════════════════════════════════
//  VOLUME FOOTPRINT  (per price-level buy/sell tick counts inside each candle)
//  Data comes from candle.footprint, sent only for candles formed since the
//  backend started streaming (historical bars loaded from the API have no
//  tick-level detail to build it from). Only draws once candles are wide
//  enough on screen to actually show something -- otherwise it's just noise.
// ═══════════════════════════════════════════════
class FootprintRenderer {
  draw(ctx, ts, ps, candles, w, h){
    if(!CFG.footprint.enabled) return;
    if(ts.spacing < CFG.footprint.minBarWidth) return;
    const vis = ts.visible(w);
    const cw = Math.max(1.5, ts.spacing * 0.72);
    const halfCol = Math.max(4, cw/2 - 2);
    const showNumbers = cw >= 70;
    ctx.save();
    ctx.font = showNumbers ? '9px monospace' : '8px monospace';
    ctx.textBaseline = 'middle';
    for(let i = vis.start; i <= vis.end; i++){
      const c = candles[i];
      if(!c || !c.footprint || !c.footprint.length) continue;
      const x = ts.idxToX(i);
      if(x < -cw || x > w + cw) continue;
      const rows = c.footprint;
      let maxVol = 1;
      rows.forEach(r => { maxVol = Math.max(maxVol, r.buy + r.sell); });
      // faint centerline so the split reads clearly even with tiny bars
      ctx.strokeStyle = 'rgba(255,255,255,0.12)';
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.moveTo(x, ps.toY(rows[0].price, h));
      ctx.lineTo(x, ps.toY(rows[rows.length-1].price, h));
      ctx.stroke();
      rows.forEach(r => {
        const y = ps.toY(r.price, h);
        const sellW = Math.max(1, (r.sell / maxVol) * halfCol);
        const buyW  = Math.max(1, (r.buy  / maxVol) * halfCol);
        ctx.globalAlpha = 0.85;
        ctx.fillStyle = CFG.footprint.sellColor;
        ctx.fillRect(x - sellW, y - 2, sellW, 4);
        ctx.fillStyle = CFG.footprint.buyColor;
        ctx.fillRect(x, y - 2, buyW, 4);
        ctx.globalAlpha = 1;
        if(showNumbers){
          ctx.fillStyle = '#cfd4dc';
          ctx.textAlign = 'right';
          ctx.fillText(String(r.sell), x - halfCol - 3, y);
          ctx.textAlign = 'left';
          ctx.fillText(String(r.buy), x + halfCol + 3, y);
        }
      });
    }
    ctx.restore();
  }
}

// ═══════════════════════════════════════════════
//  DRAWING TOOLS  (TradingView-style: trend line,
//  horizontal line, price range, rectangle)
// ═══════════════════════════════════════════════
class DrawingManager {
  constructor(chart){
    this.chart = chart;
    this.tool = null;          // 'trend' | 'hline' | 'range' | 'rect' | null
    this.drawings = [];        // {id,type,color,lineStyle,locked,p1:{idx,price},p2:{idx,price}}
    this.draft = null;         // drawing in progress
    this.selectedId = null;
    this.hoverId = null;
    this._idSeq = 1;
    this._dragHandle = null;   // 'p1'|'p2'|'body' while dragging a selected drawing
    this._dragStart = null;
    this.onSelectionChange = null; // callback(drawingOrNull)
  }
  setTool(tool){
    this.tool = tool;
    this.draft = null;
    this._select(null);
    this.chart.mainCv.style.cursor = tool ? 'crosshair' : 'crosshair';
    this.chart.request();
  }
  _select(id){
    this.selectedId = id;
    if(this.onSelectionChange) this.onSelectionChange(this.getSelected());
  }
  getSelected(){ return this.selectedId==null ? null : this.drawings.find(d=>d.id===this.selectedId)||null; }
  clearAll(){ this.drawings = []; this._select(null); this.chart.request(); }
  deleteSelected(){
    if(this.selectedId==null) return;
    this.drawings = this.drawings.filter(d=>d.id!==this.selectedId);
    this._select(null);
    this.chart.request();
  }
  duplicateSelected(){
    const d=this.getSelected(); if(!d) return;
    const copy={...d, id:this._idSeq++,
      p1:{idx:d.p1.idx+3, price:d.p1.price}, p2:{idx:d.p2.idx+3, price:d.p2.price}};
    this.drawings.push(copy);
    this._select(copy.id);
    this.chart.request();
  }
  toggleLockSelected(){
    const d=this.getSelected(); if(!d) return;
    d.locked=!d.locked;
    if(this.onSelectionChange) this.onSelectionChange(d);
    this.chart.request();
  }
  setSelectedColor(color){
    const d=this.getSelected(); if(!d) return;
    d.color=color; this.chart.request();
  }
  setSelectedStyle(style){
    const d=this.getSelected(); if(!d) return;
    d.lineStyle=style; this.chart.request();
  }
  _toPoint(x,y){
    const ts=this.chart.ts, ps=this.chart.ps, h=this.chart.ch;
    return { idx: ts.xToIdx(x), price: ps.fromY(y,h) };
  }
  _toXY(pt){
    const ts=this.chart.ts, ps=this.chart.ps, h=this.chart.ch;
    return { x: ts.idxToX(pt.idx), y: ps.toY(pt.price,h) };
  }
  // ── Mouse handling: returns true if it consumed the event ──
  onMouseDown(x,y){
    if(this.tool){
      const pt = this._toPoint(x,y);
      if(this.tool==='hline'){
        const d={id:this._idSeq++, type:'hline', color:CFG.draw.color, lineStyle:CFG.draw.lineStyle, locked:false, p1:pt, p2:pt};
        this.drawings.push(d);
        this.tool=null; this.chart.request();
        document.querySelectorAll('.draw-tool-btn').forEach(b=>b.classList.remove('active'));
        this._select(d.id);
        return true;
      }
      if(!this.draft){
        this.draft = {type:this.tool, color:CFG.draw.color, lineStyle:CFG.draw.lineStyle, locked:false, p1:pt, p2:pt};
        return true;
      } else {
        this.draft.p2 = pt;
        const d={id:this._idSeq++, ...this.draft};
        this.drawings.push(d);
        this.draft = null;
        this.tool = null;
        document.querySelectorAll('.draw-tool-btn').forEach(b=>b.classList.remove('active'));
        this.chart.request();
        this._select(d.id);
        return true;
      }
    }
    // selection / drag mode
    const hit = this._hitTest(x,y);
    if(hit){
      const hitDrawing = this.drawings.find(d=>d.id===hit.id);
      this._select(hit.id);
      if(!hitDrawing.locked){
        this._dragHandle = hit.handle;
        this._dragStart = this._toPoint(x,y);
        this._dragOrig = JSON.parse(JSON.stringify(hitDrawing));
      }
      this.chart.request();
      return true;
    }
    if(this.selectedId!=null){ this._select(null); this.chart.request(); }
    return false;
  }
  onMouseMove(x,y){
    if(this.draft){ this.draft.p2 = this._toPoint(x,y); this.chart.request(); return true; }
    if(this._dragHandle && this.selectedId!=null){
      const cur = this._toPoint(x,y);
      const d = this.drawings.find(dd=>dd.id===this.selectedId);
      if(!d || d.locked) return false;
      const dIdx = cur.idx - this._dragStart.idx;
      const dPrice = cur.price - this._dragStart.price;
      if(this._dragHandle==='p1'){ d.p1 = {idx:cur.idx, price: d.type==='hline'?d.p1.price:cur.price}; }
      else if(this._dragHandle==='p2'){ d.p2 = {idx:cur.idx, price: d.type==='hline'?d.p2.price:cur.price}; }
      else if(this._dragHandle==='body'){
        d.p1 = {idx:this._dragOrig.p1.idx+dIdx, price: d.type==='hline'?this._dragOrig.p1.price+dPrice : this._dragOrig.p1.price+dPrice};
        d.p2 = {idx:this._dragOrig.p2.idx+dIdx, price: d.type==='hline'?this._dragOrig.p2.price+dPrice : this._dragOrig.p2.price+dPrice};
      }
      if(this.onSelectionChange) this.onSelectionChange(d);
      this.chart.request();
      return true;
    }
    if(!this.tool){
      const hit = this._hitTest(x,y);
      const newHover = hit?hit.id:null;
      if(newHover!==this.hoverId){ this.hoverId=newHover; this.chart.request(); }
      const hitDrawing = hit && this.drawings.find(d=>d.id===hit.id);
      this.chart.mainCv.style.cursor = hit ? (hitDrawing&&hitDrawing.locked ? 'not-allowed' : (hit.handle==='body'?'move':'pointer')) : 'crosshair';
    }
    return false;
  }
  onMouseUp(){
    if(this._dragHandle){ this._dragHandle=null; this._dragStart=null; this._dragOrig=null; return true; }
    return false;
  }
  onKeyDown(e){
    if((e.key==='Delete'||e.key==='Backspace') && this.selectedId!=null){
      const tag=(document.activeElement&&document.activeElement.tagName)||'';
      if(tag==='INPUT'||tag==='TEXTAREA') return;
      this.deleteSelected();
    }
    if(e.key==='Escape'){
      this.tool=null; this.draft=null; this._select(null);
      document.querySelectorAll('.draw-tool-btn').forEach(b=>b.classList.remove('active'));
      this.chart.request();
    }
  }
  _hitTest(x,y){
    const tol = 7;
    for(let i=this.drawings.length-1;i>=0;i--){
      const d = this.drawings[i];
      const a = this._toXY(d.p1), b = this._toXY(d.p2);
      if(Math.hypot(x-a.x,y-a.y)<tol) return {id:d.id,handle:'p1'};
      if(Math.hypot(x-b.x,y-b.y)<tol) return {id:d.id,handle:'p2'};
      if(d.type==='trend'){
        if(this._distToSeg(x,y,a.x,a.y,b.x,b.y)<tol) return {id:d.id,handle:'body'};
      } else if(d.type==='hline'){
        if(Math.abs(y-a.y)<tol) return {id:d.id,handle:'body'};
      } else if(d.type==='rect'||d.type==='range'||d.type==='fib'){
        const x0=Math.min(a.x,b.x), x1=Math.max(a.x,b.x), y0=Math.min(a.y,b.y), y1=Math.max(a.y,b.y);
        const onBorder = (Math.abs(x-x0)<tol||Math.abs(x-x1)<tol||Math.abs(y-y0)<tol||Math.abs(y-y1)<tol)
                          && x>=x0-tol && x<=x1+tol && y>=y0-tol && y<=y1+tol;
        const inside = x>=x0 && x<=x1 && y>=y0 && y<=y1;
        if(onBorder) return {id:d.id,handle:'body'};
        if(inside && d.type==='range') return {id:d.id,handle:'body'};
      }
    }
    return null;
  }
  _distToSeg(px,py,x1,y1,x2,y2){
    const dx=x2-x1, dy=y2-y1;
    const len2 = dx*dx+dy*dy;
    if(len2===0) return Math.hypot(px-x1,py-y1);
    let t = ((px-x1)*dx+(py-y1)*dy)/len2;
    t = Math.max(0,Math.min(1,t));
    const cx=x1+t*dx, cy=y1+t*dy;
    return Math.hypot(px-cx,py-cy);
  }
  _dashFor(style){
    if(style==='dashed') return [7,5];
    if(style==='dotted') return [2,4];
    return [];
  }
  draw(ctx,w,h){
    const all = this.draft ? [...this.drawings, {id:'__draft',...this.draft}] : this.drawings;
    all.forEach(d=>this._drawOne(ctx,w,h,d));
  }
  _drawOne(ctx,w,h,d){
    const a=this._toXY(d.p1), b=this._toXY(d.p2);
    const selected = d.id===this.selectedId;
    const hovered = d.id===this.hoverId;
    const dash = this._dashFor(d.lineStyle);
    ctx.save();
    ctx.strokeStyle = d.color;
    ctx.fillStyle = d.color;
    ctx.lineWidth = selected?2.2:1.6;
    ctx.setLineDash(dash);

    if(d.type==='trend'){
      ctx.beginPath(); ctx.moveTo(a.x,a.y); ctx.lineTo(b.x,b.y); ctx.stroke();
    } else if(d.type==='hline'){
      ctx.beginPath(); ctx.moveTo(0,a.y); ctx.lineTo(w,a.y); ctx.stroke();
      ctx.setLineDash([]);
      // price label
      const priceTxt = d.p1.price.toFixed(PRICE_DECIMALS);
      ctx.font='10px monospace';
      const tw=ctx.measureText(priceTxt).width+10;
      ctx.fillStyle=d.color; ctx.fillRect(w-tw-2,a.y-9,tw,18);
      ctx.fillStyle='#000'; ctx.textAlign='center'; ctx.textBaseline='middle';
      ctx.fillText(priceTxt,w-tw/2-2,a.y+1);
    } else if(d.type==='rect'){
      const x0=Math.min(a.x,b.x), x1=Math.max(a.x,b.x), y0=Math.min(a.y,b.y), y1=Math.max(a.y,b.y);
      ctx.globalAlpha=0.18; ctx.setLineDash([]); ctx.fillRect(x0,y0,x1-x0,y1-y0);
      ctx.globalAlpha=1; ctx.setLineDash(dash); ctx.strokeRect(x0,y0,x1-x0,y1-y0);
    } else if(d.type==='range'){
      // TradingView-style price-range box: filled zone, dashed vertical
      // drop-line from the start anchor down to the time axis, and a
      // horizontal centerline with an arrowhead pointing toward p2.
      const x0=Math.min(a.x,b.x), x1=Math.max(a.x,b.x), y0=Math.min(a.y,b.y), y1=Math.max(a.y,b.y);
      ctx.globalAlpha=0.35; ctx.setLineDash([]); ctx.fillRect(x0,y0,x1-x0,y1-y0);
      ctx.globalAlpha=1; ctx.setLineDash(dash); ctx.strokeRect(x0,y0,x1-x0,y1-y0);

      // dashed vertical line from p1 down to the time axis
      ctx.setLineDash([3,3]); ctx.lineWidth=1;
      ctx.beginPath(); ctx.moveTo(a.x,y1); ctx.lineTo(a.x,h); ctx.stroke();

      // horizontal centerline with arrowhead toward the second anchor
      const midY=(y0+y1)/2;
      ctx.setLineDash([]); ctx.lineWidth=selected?2.2:1.6;
      const goingRight = b.x>=a.x;
      const lineStartX = x0, lineEndX = goingRight? x1-9 : x1;
      ctx.beginPath(); ctx.moveTo(goingRight?lineStartX:x1, midY); ctx.lineTo(lineEndX, midY); ctx.stroke();
      ctx.beginPath();
      if(goingRight){
        ctx.moveTo(x1,midY); ctx.lineTo(x1-9,midY-5); ctx.lineTo(x1-9,midY+5);
      } else {
        ctx.moveTo(x0,midY); ctx.lineTo(x0+9,midY-5); ctx.lineTo(x0+9,midY+5);
      }
      ctx.closePath(); ctx.fill();

      const priceDiff = d.p2.price-d.p1.price;
      const pctDiff = (priceDiff/d.p1.price)*100;
      const bars = Math.round(Math.abs(d.p2.idx-d.p1.idx));
      const label = (priceDiff>=0?'+':'')+priceDiff.toFixed(PRICE_DECIMALS)+'  ('+(pctDiff>=0?'+':'')+pctDiff.toFixed(2)+'%)  '+bars+' bars';
      ctx.font='bold 11px Segoe UI'; ctx.textAlign='center'; ctx.textBaseline='bottom';
      ctx.fillStyle=d.color;
      ctx.fillText(label, (x0+x1)/2, y0-6);
    } else if(d.type==='fib'){
      // Standard retracement ratios, 0% at the first anchor, 100% at the second.
      const FIB_LEVELS = [0, 0.236, 0.382, 0.5, 0.618, 0.786, 1];
      const FIB_COLORS = ['#e0312b','#ff8c00','#ffd23f','#7ea816','#00b4ff','#00ffea','#9d7fff'];
      const x0=Math.min(a.x,b.x), x1=Math.max(a.x,b.x);
      const p1p=d.p1.price, p2p=d.p2.price;

      // faint fill spanning the full retracement zone
      ctx.setLineDash([]); ctx.globalAlpha=0.06; ctx.fillStyle=d.color;
      ctx.fillRect(x0, Math.min(a.y,b.y), x1-x0, Math.abs(b.y-a.y));
      ctx.globalAlpha=1;

      ctx.font='10px monospace'; ctx.textAlign='left'; ctx.textBaseline='middle';
      FIB_LEVELS.forEach((lv,i)=>{
        const price = p1p + (p2p-p1p)*lv;
        const ly = this.chart.ps.toY(price, h);
        const lc = FIB_COLORS[i%FIB_COLORS.length];
        ctx.setLineDash(lv===0||lv===1 ? [] : dash);
        ctx.strokeStyle=lc; ctx.lineWidth=selected?2:1.4;
        ctx.beginPath(); ctx.moveTo(x0,ly); ctx.lineTo(x1,ly); ctx.stroke();
        ctx.setLineDash([]);
        const label=(lv*100).toFixed(1)+'%  '+price.toFixed(PRICE_DECIMALS);
        ctx.fillStyle=lc; ctx.fillText(label, x1+4, ly);
      });
    }

    if(selected||hovered){
      ctx.setLineDash([]);
      [a,b].forEach(pt=>{
        ctx.beginPath(); ctx.arc(pt.x,pt.y,selected?5:4,0,Math.PI*2);
        ctx.fillStyle='#161a20'; ctx.fill();
        ctx.lineWidth=2; ctx.strokeStyle=selected?'#fff':d.color; ctx.stroke();
      });
    }
    if(d.locked){
      const lx=(a.x+b.x)/2, ly=Math.min(a.y,b.y)-18;
      ctx.setLineDash([]); ctx.font='11px sans-serif'; ctx.textAlign='center'; ctx.textBaseline='middle';
      ctx.fillStyle=d.color; ctx.fillText('🔒',lx,ly);
    }
    ctx.restore();
  }
}

// ═══════════════════════════════════════════════
//  MAIN RENDERER  (HD / crisp-line optimized)
// ═══════════════════════════════════════════════
class Renderer {
  constructor(cv){
    this.cv=cv;
    // alpha:true so the wallpaper layer behind the canvas can show through when active
    this.ctx=cv.getContext('2d', { alpha:true, desynchronized:true });
    // Cap DPR at 2 for perf headroom on very high-density displays while still HD
    this.dpr=Math.min(window.devicePixelRatio||1, 2);
  }
  resize(w,h){
    this.w=w; this.h=h;
    this.cv.width=Math.round(w*this.dpr); this.cv.height=Math.round(h*this.dpr);
    this.cv.style.width=w+'px'; this.cv.style.height=h+'px';
    this.ctx.setTransform(1,0,0,1,0,0); this.ctx.scale(this.dpr,this.dpr);
    this.ctx.imageSmoothingEnabled = true;
    this.ctx.imageSmoothingQuality = 'high';
  }
  clear(){
    if(WALLPAPER.active){
      // Transparent clear lets the wallpaper layer show through behind candles
      this.ctx.clearRect(0,0,this.w,this.h);
    } else {
      this.ctx.fillStyle=CFG.colors.bg; this.ctx.fillRect(0,0,this.w,this.h);
    }
  }
  drawGrid(ps,ts){
    const {ctx,w,h}=this;
    ctx.save();
    ctx.strokeStyle=CFG.colors.grid; ctx.lineWidth=1;
    ctx.beginPath();
    const rng=ps.max-ps.min, step=rng/6;
    for(let i=0;i<=6;i++){
      const y=Math.round(ps.toY(ps.min+step*i,h))+0.5;
      ctx.moveTo(0,y); ctx.lineTo(w,y);
    }
    const vis=ts.visible(w), skip=Math.max(1,Math.floor((vis.end-vis.start)/6));
    for(let i=vis.start;i<=vis.end;i+=skip){
      const x=Math.round(ts.idxToX(i))+0.5;
      if(x<0||x>w) continue;
      ctx.moveTo(x,0); ctx.lineTo(x,h);
    }
    ctx.stroke();
    ctx.restore();
  }
  drawCandles(candles,ts,ps){
    const {ctx,w,h}=this, vis=ts.visible(w);
    const cw=Math.max(1.5,ts.spacing*0.72);
    // Batch wicks per color first (fewer state switches = faster GPU/CPU paint)
    ctx.lineWidth=1;
    ctx.strokeStyle=CFG.colors.up;
    ctx.beginPath();
    for(let i=vis.start;i<=vis.end;i++){
      const c=candles[i]; if(!c) continue;
      if(c.close<c.open) continue;
      const x=ts.idxToX(i);
      if(x<-cw||x>w+cw) continue;
      ctx.moveTo(x,ps.toY(c.high,h)); ctx.lineTo(x,ps.toY(c.low,h));
    }
    ctx.stroke();
    ctx.strokeStyle=CFG.colors.down;
    ctx.beginPath();
    for(let i=vis.start;i<=vis.end;i++){
      const c=candles[i]; if(!c) continue;
      if(c.close>=c.open) continue;
      const x=ts.idxToX(i);
      if(x<-cw||x>w+cw) continue;
      ctx.moveTo(x,ps.toY(c.high,h)); ctx.lineTo(x,ps.toY(c.low,h));
    }
    ctx.stroke();
    // Bodies
    for(let i=vis.start;i<=vis.end;i++){
      const c=candles[i]; if(!c) continue;
      const x=ts.idxToX(i);
      if(x<-cw||x>w+cw) continue;
      const yo=ps.toY(c.open,h), yc=ps.toY(c.close,h);
      const isUp=c.close>=c.open;
      ctx.fillStyle=isUp?CFG.colors.up:CFG.colors.down;
      const bt=Math.min(yo,yc), bh=Math.max(1,Math.abs(yc-yo));
      ctx.fillRect(x-cw/2,bt,cw,bh);
    }
  }
  drawMA(ma,ts,ps){
    if(!CFG.ma.enabled||!ma.length) return;
    const {ctx,w,h}=this, vis=ts.visible(w);
    ctx.save();
    ctx.strokeStyle=CFG.ma.color; ctx.lineWidth=1.8; ctx.setLineDash([]);
    ctx.lineJoin='round'; ctx.lineCap='round';
    ctx.beginPath();
    let started=false;
    for(let i=vis.start;i<=vis.end;i++){
      if(i>=ma.length||ma[i]===null) continue;
      const x=ts.idxToX(i), y=ps.toY(ma[i],h);
      if(!started){ ctx.moveTo(x,y); started=true; } else ctx.lineTo(x,y);
    }
    ctx.stroke();
    ctx.restore();
  }
  drawCrosshair(cx,cy){
    const {ctx,w,h}=this;
    ctx.save();
    ctx.strokeStyle=CFG.colors.crosshair; ctx.lineWidth=1; ctx.setLineDash([4,4]);
    ctx.beginPath();
    ctx.moveTo(cx,0); ctx.lineTo(cx,h);
    ctx.moveTo(0,cy); ctx.lineTo(w,cy);
    ctx.stroke();
    ctx.restore();
  }
  // ── Chart type: line ──
  drawLine(candles,ts,ps){
    const {ctx,w,h}=this, vis=ts.visible(w);
    ctx.save();
    ctx.strokeStyle=CFG.colors.up; ctx.lineWidth=1.8; ctx.lineJoin='round'; ctx.lineCap='round';
    ctx.beginPath();
    let started=false;
    for(let i=vis.start;i<=vis.end;i++){
      const c=candles[i]; if(!c) continue;
      const x=ts.idxToX(i), y=ps.toY(c.close,h);
      if(!started){ ctx.moveTo(x,y); started=true; } else ctx.lineTo(x,y);
    }
    ctx.stroke();
    ctx.restore();
  }
  // ── Chart type: area (line + gradient fill to the bottom of the pane) ──
  drawArea(candles,ts,ps){
    const {ctx,w,h}=this, vis=ts.visible(w);
    if(vis.end<vis.start) return;
    ctx.save();
    const grad=ctx.createLinearGradient(0,0,0,h);
    grad.addColorStop(0,'rgba(0,180,255,.35)');
    grad.addColorStop(1,'rgba(0,180,255,0)');
    ctx.beginPath();
    let started=false, firstX=0, lastX=0;
    for(let i=vis.start;i<=vis.end;i++){
      const c=candles[i]; if(!c) continue;
      const x=ts.idxToX(i), y=ps.toY(c.close,h);
      if(!started){ ctx.moveTo(x,y); started=true; firstX=x; } else ctx.lineTo(x,y);
      lastX=x;
    }
    ctx.lineTo(lastX,h); ctx.lineTo(firstX,h); ctx.closePath();
    ctx.fillStyle=grad; ctx.fill();
    ctx.restore();
    this.drawLine(candles,ts,ps);
  }
  // ── Volume histogram, anchored to the bottom of the main pane using its own
  // local max so it stays readable regardless of the price scale in view. ──
  drawVolume(candles,ts,ps,w,h){
    const vis=ts.visible(w);
    let maxVol=0;
    for(let i=vis.start;i<=vis.end;i++){ if(candles[i]) maxVol=Math.max(maxVol,candles[i].volume||0); }
    if(maxVol<=0) return; // OTC/synthetic feeds often report 0 volume — nothing useful to draw
    const {ctx}=this;
    const paneH=h*CFG.volume.heightPct;
    const cw=Math.max(1.5,ts.spacing*0.72);
    ctx.save();
    for(let i=vis.start;i<=vis.end;i++){
      const c=candles[i]; if(!c) continue;
      const x=ts.idxToX(i);
      if(x<-cw||x>w+cw) continue;
      const vh=Math.max(1,(c.volume||0)/maxVol*paneH);
      ctx.fillStyle=c.close>=c.open?CFG.volume.upColor:CFG.volume.downColor;
      ctx.fillRect(x-cw/2,h-vh,cw,vh);
    }
    ctx.restore();
  }
  // ── Bollinger Bands overlay on the main price pane ──
  drawBollinger(bb,ts,ps){
    if(!bb||!bb.length) return;
    const {ctx,w,h}=this, vis=ts.visible(w);
    ctx.save();
    // Shaded band between upper/lower
    ctx.beginPath();
    let started=false;
    for(let i=vis.start;i<=vis.end;i++){
      if(!bb[i]) continue;
      const x=ts.idxToX(i), y=ps.toY(bb[i].upper,h);
      if(!started){ ctx.moveTo(x,y); started=true; } else ctx.lineTo(x,y);
    }
    for(let i=vis.end;i>=vis.start;i--){
      if(!bb[i]) continue;
      const x=ts.idxToX(i), y=ps.toY(bb[i].lower,h);
      ctx.lineTo(x,y);
    }
    ctx.closePath();
    ctx.fillStyle=LiquiditySweepRenderer.hexToRgba(CFG.bb.color,0.08);
    ctx.fill();
    // Upper / mid / lower lines
    [['upper',1],['mid',0.6],['lower',1]].forEach(([key,alpha])=>{
      ctx.beginPath();
      let s2=false;
      for(let i=vis.start;i<=vis.end;i++){
        if(!bb[i]) continue;
        const x=ts.idxToX(i), y=ps.toY(bb[i][key],h);
        if(!s2){ ctx.moveTo(x,y); s2=true; } else ctx.lineTo(x,y);
      }
      ctx.strokeStyle=LiquiditySweepRenderer.hexToRgba(CFG.bb.color,alpha);
      ctx.lineWidth=key==='mid'?1:1.3;
      ctx.setLineDash(key==='mid'?[3,3]:[]);
      ctx.stroke();
    });
    ctx.restore();
  }
  // ── RSI oscillator, drawn as an inline bottom strip of the main canvas
  // (own 0-100 scale, independent of the price scale) ──
  drawRSI(rsi,ts,w,h){
    if(!rsi||!rsi.length) return;
    const vis=ts.visible(w);
    const {ctx}=this;
    const paneH=h*CFG.rsi.heightPct, top=h-paneH;
    const toY=v=>top+paneH-(v/100)*paneH;
    ctx.save();
    ctx.fillStyle='rgba(0,0,0,.28)'; ctx.fillRect(0,top,w,paneH);
    ctx.strokeStyle='rgba(255,255,255,.12)'; ctx.setLineDash([3,3]); ctx.lineWidth=1;
    [30,70].forEach(lvl=>{ ctx.beginPath(); ctx.moveTo(0,toY(lvl)); ctx.lineTo(w,toY(lvl)); ctx.stroke(); });
    ctx.setLineDash([]);
    ctx.strokeStyle=CFG.rsi.color; ctx.lineWidth=1.4; ctx.beginPath();
    let started=false;
    for(let i=vis.start;i<=vis.end;i++){
      if(rsi[i]===null||rsi[i]===undefined) continue;
      const x=ts.idxToX(i), y=toY(rsi[i]);
      if(!started){ ctx.moveTo(x,y); started=true; } else ctx.lineTo(x,y);
    }
    ctx.stroke();
    ctx.fillStyle='#8892a0'; ctx.font='10px sans-serif';
    ctx.fillText('RSI '+CFG.rsi.period,4,top+11);
    ctx.restore();
  }
  // ── MACD oscillator: histogram + MACD/signal lines, own symmetric scale ──
  drawMACD(macd,ts,w,h){
    if(!macd||!macd.length) return;
    const vis=ts.visible(w);
    const {ctx}=this;
    const paneH=h*CFG.macd.heightPct;
    // Stack below the RSI strip if RSI is also enabled, otherwise anchor to the bottom
    const top=h-paneH-(CFG.rsi.enabled?h*CFG.rsi.heightPct:0);
    let maxAbs=0;
    for(let i=vis.start;i<=vis.end;i++){ if(macd[i]) maxAbs=Math.max(maxAbs,Math.abs(macd[i].macd),Math.abs(macd[i].signal),Math.abs(macd[i].hist)); }
    if(maxAbs<=0) maxAbs=1;
    const mid=top+paneH/2;
    const toY=v=>mid-(v/maxAbs)*(paneH/2*0.9);
    const cw=Math.max(1,ts.spacing*0.6);
    ctx.save();
    ctx.fillStyle='rgba(0,0,0,.28)'; ctx.fillRect(0,top,w,paneH);
    ctx.strokeStyle='rgba(255,255,255,.12)'; ctx.beginPath(); ctx.moveTo(0,mid); ctx.lineTo(w,mid); ctx.stroke();
    for(let i=vis.start;i<=vis.end;i++){
      if(!macd[i]) continue;
      const x=ts.idxToX(i);
      if(x<-cw||x>w+cw) continue;
      const y=toY(macd[i].hist);
      ctx.fillStyle=macd[i].hist>=0?CFG.macd.histUpColor:CFG.macd.histDownColor;
      ctx.fillRect(x-cw/2,Math.min(y,mid),cw,Math.max(1,Math.abs(y-mid)));
    }
    [['macd',CFG.macd.lineColor],['signal',CFG.macd.signalColor]].forEach(([key,color])=>{
      ctx.beginPath(); let s2=false;
      for(let i=vis.start;i<=vis.end;i++){
        if(!macd[i]) continue;
        const x=ts.idxToX(i), y=toY(macd[i][key]);
        if(!s2){ ctx.moveTo(x,y); s2=true; } else ctx.lineTo(x,y);
      }
      ctx.strokeStyle=color; ctx.lineWidth=1.3; ctx.stroke();
    });
    ctx.fillStyle='#8892a0'; ctx.font='10px sans-serif';
    ctx.fillText('MACD '+CFG.macd.fast+','+CFG.macd.slow+','+CFG.macd.signal,4,top+11);
    ctx.restore();
  }
  // ── User-placed price alert lines ──
  drawPriceAlerts(alerts,ps,w,h){
    if(!alerts||!alerts.length) return;
    const {ctx}=this;
    ctx.save();
    alerts.forEach(a=>{
      const y=ps.toY(a.price,h);
      if(y<-10||y>h+10) return;
      ctx.strokeStyle=a.fired?'rgba(255,210,63,.35)':'#ffd23f';
      ctx.lineWidth=1.2; ctx.setLineDash([6,4]);
      ctx.beginPath(); ctx.moveTo(0,y); ctx.lineTo(w,y); ctx.stroke();
      ctx.setLineDash([]);
      ctx.fillStyle=a.fired?'rgba(255,210,63,.5)':'#ffd23f';
      ctx.font='10px sans-serif';
      ctx.fillText('🔔 '+a.price.toFixed(PRICE_DECIMALS),6,y-4);
    });
    ctx.restore();
  }
}
class AxisRenderer {
  constructor(cv,axis){
    this.cv=cv;
    this.ctx=cv.getContext('2d', { alpha:false, desynchronized:true });
    this.dpr=Math.min(window.devicePixelRatio||1, 2);
    this.axis=axis;
  }
  resize(w,h){
    this.cv.width=Math.round(w*this.dpr); this.cv.height=Math.round(h*this.dpr);
    this.cv.style.width=w+'px'; this.cv.style.height=h+'px';
    this.ctx.setTransform(1,0,0,1,0,0); this.ctx.scale(this.dpr,this.dpr);
    this.ctx.imageSmoothingEnabled = true;
    this.ctx.imageSmoothingQuality = 'high';
  }
  renderPrice(ps,h){
    const {ctx}=this, w=this.cv.width/this.dpr;
    ctx.clearRect(0,0,w,h); ctx.fillStyle=CFG.colors.bg; ctx.fillRect(0,0,w,h);
    ctx.fillStyle=CFG.colors.text; ctx.font='11px monospace'; ctx.textAlign='left'; ctx.textBaseline='middle';
    const rng=ps.max-ps.min, step=rng/6;
    for(let i=0;i<=6;i++){
      const price=ps.min+step*i, y=ps.toY(price,h);
      ctx.fillText(price>=1000?price.toFixed(2):price.toFixed(PRICE_DECIMALS),4,y);
    }
  }
  renderTime(ts,candles,w){
    const {ctx}=this, h=this.cv.height/this.dpr;
    ctx.clearRect(0,0,w,h); ctx.fillStyle=CFG.colors.bg; ctx.fillRect(0,0,w,h);
    ctx.fillStyle=CFG.colors.text; ctx.font='11px monospace'; ctx.textAlign='center'; ctx.textBaseline='top';
    const vis=ts.visible(w), skip=Math.max(1,Math.floor((vis.end-vis.start)/6));
    for(let i=vis.start;i<=vis.end;i+=skip){
      const x=ts.idxToX(i); if(x<30||x>w-30) continue;
      const c=candles[i]; if(!c) continue;
      const d=new Date(c.time*1000);
      ctx.fillText(d.getHours().toString().padStart(2,'0')+':'+d.getMinutes().toString().padStart(2,'0'),x,6);
    }
  }
}

// ═══════════════════════════════════════════════
//  MAIN CHART CLASS  (160 FPS render loop)
// ═══════════════════════════════════════════════
class RiskyXChart {
  constructor(){
    this.container = document.getElementById('chart-container');
    this.mainCv    = document.getElementById('main-canvas');
    this.priceCv   = document.getElementById('price-canvas');
    this.timeCv    = document.getElementById('time-canvas');
    this.renderer  = new Renderer(this.mainCv);
    this.priceAx   = new AxisRenderer(this.priceCv,'price');
    this.timeAx    = new AxisRenderer(this.timeCv,'time');
    this.ts        = new TimeScale();
    this.ps        = new PriceScale();
    this.candles   = [];
    this.ma        = [];
    this.bb        = [];
    this.rsi       = [];
    this.macd      = [];
    this.haCandles = [];
    this.sweep     = new LiquiditySweepRenderer();
    this.smc       = new SMC3DRenderer();
    this.xray      = new XRayRenderer();
    this.footprint = new FootprintRenderer();
    this.draw      = new DrawingManager(this);
    this.crosshair = {x:-1,y:-1,active:false};
    this.dragging  = false;
    this.lastX     = 0;
    this.autoScroll= true;
    this.psDirty   = true;
    this.dirty     = true;
    this.cw=0; this.ch=0;

    // FPS tracking
    this._fpsFrames=0; this._fpsLast=performance.now(); this._fpsValue=0;

    this._init();
  }
  _init(){
    this._resize();
    this._events();
    this._startLoop();
    // Some host windows (Chrome app-mode restoring a maximized/previous size)
    // haven't finished their final layout pass on the very first synchronous
    // resize, so re-measure once more shortly after to catch any mismatch.
    requestAnimationFrame(()=>this._resize());
    setTimeout(()=>this._resize(),250);
    setTimeout(()=>{ document.getElementById('loading').style.display='none'; },400);
  }
  _resize(){
    const rect=this.container.getBoundingClientRect();
    const pa=65, ta=30;
    this.cw=rect.width-pa; this.ch=rect.height-ta-PAIRBAR_OFFSET;
    this.renderer.resize(this.cw,this.ch);
    this.priceAx.resize(pa,this.ch);
    this.timeAx.resize(this.cw,ta);
    this.mainCv.style.cssText='width:'+this.cw+'px;height:'+this.ch+'px;top:'+PAIRBAR_OFFSET+'px;left:0';
    this.priceCv.style.cssText='width:'+pa+'px;height:'+this.ch+'px;right:0;top:'+PAIRBAR_OFFSET+'px';
    this.timeCv.style.cssText='width:'+this.cw+'px;height:'+ta+'px;bottom:0;left:0';
    this.psDirty=true; this.dirty=true;
  }
  _events(){
    const cv=this.mainCv;
    cv.addEventListener('mousedown',e=>{
      const r=cv.getBoundingClientRect();
      const lx=e.clientX-r.left, ly=e.clientY-r.top;
      if(this.draw.onMouseDown(lx,ly)){ this.dirty=true; return; }
      this.dragging=true; this.autoScroll=false; this.lastX=e.clientX; cv.style.cursor='grabbing';
    });
    window.addEventListener('mousemove',e=>{
      const r=cv.getBoundingClientRect();
      this.crosshair={x:e.clientX-r.left,y:e.clientY-r.top,active:true};
      if(this.draw.onMouseMove(this.crosshair.x,this.crosshair.y)){ this._updateInfo(); this.dirty=true; return; }
      if(this.dragging){ this.ts.scroll(e.clientX-this.lastX); this.lastX=e.clientX; this.psDirty=true; }
      this._updateInfo(); this.dirty=true;
    });
    window.addEventListener('mouseup',()=>{ if(this.draw.onMouseUp()){ this.dirty=true; return; } this.dragging=false; cv.style.cursor='crosshair'; });
    cv.addEventListener('mouseleave',()=>{ this.crosshair.active=false; document.getElementById('info-panel').style.display='none'; this.dirty=true; });
    cv.addEventListener('wheel',e=>{
      e.preventDefault();
      this.ts.zoom(e.deltaY>0?0.88:1.13,this.crosshair.x,this.cw);
      this.psDirty=true; this.dirty=true;
    },{passive:false});
    window.addEventListener('keydown',e=>{ this.draw.onKeyDown(e); this.dirty=true; });
    window.addEventListener('resize',()=>this._resize());
    // ResizeObserver is more reliable than window.resize alone inside an Eel/Chrome
    // app-mode window — it fires directly off the container's actual box changing
    // (maximize, restore, DPI change), instead of depending on the host window
    // dispatching a resize event at the right moment.
    if(window.ResizeObserver){
      new ResizeObserver(()=>this._resize()).observe(this.container);
    }
  }
  _updateInfo(){
    const idx=Math.round(this.ts.xToIdx(this.crosshair.x));
    const c=this.candles[idx];
    if(!c||!this.crosshair.active){ document.getElementById('info-panel').style.display='none'; return; }
    const chg=((c.close-c.open)/c.open)*100, isUp=chg>=0;
    document.getElementById('i-sym').textContent=currentAsset;
    document.getElementById('i-tf').textContent=currentTimeframe;
    document.getElementById('i-date').textContent=new Date(c.time*1000).toLocaleString();
    const ce=document.getElementById('i-chg');
    ce.textContent=(isUp?'+':'')+chg.toFixed(2)+'%'; ce.className='info-value '+(isUp?'up':'down');
    const fmt=v=>v.toFixed(PRICE_DECIMALS);
    ['o','h','l','c'].forEach((k,j)=>{
      const el=document.getElementById('i-'+k);
      el.textContent=fmt([c.open,c.high,c.low,c.close][j]);
      el.className='ohlc-value '+(isUp?'up':'down');
    });
    document.getElementById('info-panel').style.display='block';
  }
  _stickRight(){ this.ts.offset=this.cw-this.candles.length*this.ts.spacing; }
  setCandles(candles,reset=false){
    this.candles=candles.map((c,i)=>({...c,index:i}));
    this.ts.setData(this.candles);
    this._calcIndicators();
    if(reset||this.autoScroll) this._stickRight();
    this.psDirty=true; this.dirty=true;
  }
  updateLast(candle){
    const last=this.candles[this.candles.length-1];
    if(!last||candle.time>last.time){
      this.candles.push({...candle,index:this.candles.length});
      if(this.autoScroll) this._stickRight();
    } else { Object.assign(last,candle); }
    this._calcIndicators();
    this._checkPriceAlerts(last?last.close:(this.candles.length?this.candles[this.candles.length-1].close:null));
    this.psDirty=true; this.dirty=true;
  }
  // Fires a toast + eel-side alert sound once per cross, using the sign change of
  // (price - alert.price) between the previous tick and this one so a fast-moving
  // candle that jumps clean over the level still triggers instead of only catching
  // an exact-equality match.
  _checkPriceAlerts(price){
    if(price===null||price===undefined||!PRICE_ALERTS.length) return;
    PRICE_ALERTS.forEach(a=>{
      if(a.fired) return;
      if(a.prevPrice===undefined){ a.prevPrice=price; return; }
      const crossed=(a.prevPrice-a.price)*(price-a.price)<=0 && a.prevPrice!==price;
      if(crossed){
        a.fired=true;
        if(typeof showPriceAlertToast==='function') showPriceAlertToast(a, price);
      }
      a.prevPrice=price;
    });
  }
  setSweepData(data){ this.sweep.update(data); this.dirty=true; }
  setSMCData(data){ this.smc.update(data); this.dirty=true; }
  setXRayData(data){ this.xray.update(data); this.dirty=true; }
  _calcMA(){
    this.ma=this.candles.map((_,i)=>{
      if(i<CFG.ma.period-1) return null;
      return this.candles.slice(i-CFG.ma.period+1,i+1).reduce((s,c)=>s+c.close,0)/CFG.ma.period;
    });
  }
  // Recomputes every indicator series that depends on the candle set. Called once
  // per candle-set change (setCandles/updateLast) rather than per-frame, since these
  // are all O(n) or O(n*period) and the render loop runs at up to 160fps.
  _calcIndicators(){
    this._calcMA();
    this._calcBB();
    this._calcRSI();
    this._calcMACD();
    this._calcHeikinAshi();
  }
  _calcBB(){
    const p=CFG.bb.period, mult=CFG.bb.mult;
    this.bb=this.candles.map((_,i)=>{
      if(i<p-1) return null;
      const win=this.candles.slice(i-p+1,i+1).map(c=>c.close);
      const mean=win.reduce((s,v)=>s+v,0)/p;
      const variance=win.reduce((s,v)=>s+(v-mean)*(v-mean),0)/p;
      const sd=Math.sqrt(variance);
      return { mid:mean, upper:mean+sd*mult, lower:mean-sd*mult };
    });
  }
  // Wilder's smoothing RSI (matches TradingView's default RSI implementation).
  _calcRSI(){
    const p=CFG.rsi.period, n=this.candles.length;
    const rsi=new Array(n).fill(null);
    if(n<p+1){ this.rsi=rsi; return; }
    let gainSum=0, lossSum=0;
    for(let i=1;i<=p;i++){
      const chg=this.candles[i].close-this.candles[i-1].close;
      if(chg>=0) gainSum+=chg; else lossSum-=chg;
    }
    let avgGain=gainSum/p, avgLoss=lossSum/p;
    rsi[p]=avgLoss===0?100:100-100/(1+avgGain/avgLoss);
    for(let i=p+1;i<n;i++){
      const chg=this.candles[i].close-this.candles[i-1].close;
      const gain=chg>0?chg:0, loss=chg<0?-chg:0;
      avgGain=(avgGain*(p-1)+gain)/p;
      avgLoss=(avgLoss*(p-1)+loss)/p;
      rsi[i]=avgLoss===0?100:100-100/(1+avgGain/avgLoss);
    }
    this.rsi=rsi;
  }
  _ema(values,period){
    const k=2/(period+1);
    const out=new Array(values.length).fill(null);
    let prev=null;
    for(let i=0;i<values.length;i++){
      if(values[i]===null||values[i]===undefined){ continue; }
      if(prev===null){ prev=values[i]; }
      else { prev=values[i]*k+prev*(1-k); }
      out[i]=prev;
    }
    return out;
  }
  _calcMACD(){
    const closes=this.candles.map(c=>c.close);
    const emaFast=this._ema(closes,CFG.macd.fast);
    const emaSlow=this._ema(closes,CFG.macd.slow);
    const macdLine=closes.map((_,i)=>(emaFast[i]!==null&&emaSlow[i]!==null)?emaFast[i]-emaSlow[i]:null);
    const signalLine=this._ema(macdLine,CFG.macd.signal);
    this.macd=closes.map((_,i)=>{
      if(macdLine[i]===null||signalLine[i]===null) return null;
      return { macd:macdLine[i], signal:signalLine[i], hist:macdLine[i]-signalLine[i] };
    });
  }
  // Heikin-Ashi is a running transform (each bar depends on the previous HA bar),
  // so it's recomputed over the full series rather than incrementally.
  _calcHeikinAshi(){
    const ha=[];
    for(let i=0;i<this.candles.length;i++){
      const c=this.candles[i];
      const close=(c.open+c.high+c.low+c.close)/4;
      const open=i===0?(c.open+c.close)/2:(ha[i-1].open+ha[i-1].close)/2;
      const high=Math.max(c.high,open,close);
      const low=Math.min(c.low,open,close);
      ha.push({ time:c.time, open, high, low, close, index:i });
    }
    this.haCandles=ha;
  }
  // Force an immediate redraw flag (kept for compatibility with existing call sites)
  request(){ this.dirty=true; }
  // Continuous render loop driven by requestAnimationFrame, paced to a 160fps target.
  // rAF still drives timing (never fight vsync — that causes tearing), but on very high
  // refresh-rate displays (165/240Hz) we skip frames once we've already hit 160fps worth
  // of renders in the last second, so we don't burn CPU/GPU on renders nobody can see.
  // Always rendering at least once per vsync tick keeps motion (price-line, countdown
  // timer, crosshair) buttery smooth even when only the live candle is ticking, while
  // psDirty/dirty flags avoid wasted recompute.
  _startLoop(){
    const TARGET_FPS = 160;
    const MIN_FRAME_MS = 1000 / TARGET_FPS;
    let lastFrameTime = 0;
    const loop = (now)=>{
      requestAnimationFrame(loop);
      const elapsed = now - lastFrameTime;
      if(elapsed < MIN_FRAME_MS - 0.5) return; // pace down to 160fps ceiling, skip excess frames
      lastFrameTime = now - (elapsed % MIN_FRAME_MS);

      this._fpsFrames++;
      if(now-this._fpsLast>=500){
        this._fpsValue=Math.round((this._fpsFrames*1000)/(now-this._fpsLast));
        this._fpsFrames=0; this._fpsLast=now;
        const fpsEl=document.getElementById('tb-fps');
        if(fpsEl) fpsEl.textContent=this._fpsValue+' FPS';
      }
      this._render();
    };
    requestAnimationFrame(loop);
  }
  _render(){
    const {cw:w,ch:h}=this;
    if(w<=0||h<=0) return;
    const vis=this.ts.visible(w);
    if(this.psDirty){ this.ps.calc(this.candles,vis.start,vis.end); this.psDirty=false; }
    // Smooth auto-scale interpolation toward target bounds every frame for fluid vertical motion
    this.ps.smooth(0.18);
    this.renderer.clear();
    if(CFG.chartType==='line') this.renderer.drawLine(this.candles,this.ts,this.ps);
    else if(CFG.chartType==='area') this.renderer.drawArea(this.candles,this.ts,this.ps);
    else if(CFG.chartType==='heikin') this.renderer.drawCandles(this.haCandles,this.ts,this.ps);
    else this.renderer.drawCandles(this.candles,this.ts,this.ps);
    if(CFG.volume.enabled) this.renderer.drawVolume(this.candles,this.ts,this.ps,w,h);
    if(CFG.bb.enabled) this.renderer.drawBollinger(this.bb,this.ts,this.ps);
    this.renderer.drawMA(this.ma,this.ts,this.ps);
    this.sweep.draw(this.renderer.ctx, this.ts, this.ps, w, h);
    this.sweep.drawDashboard(this.renderer.ctx, w, h);
    this.smc.draw(this.renderer.ctx, this.ts, this.ps, w, h);
    this.footprint.draw(this.renderer.ctx, this.ts, this.ps, this.candles, w, h);
    this.xray.draw(this.renderer.ctx, this.ts, this.ps, this.candles, w, h);
    this.draw.draw(this.renderer.ctx, w, h);
    this.renderer.drawPriceAlerts(PRICE_ALERTS,this.ps,w,h);
    if(CFG.rsi.enabled) this.renderer.drawRSI(this.rsi,this.ts,w,h);
    if(CFG.macd.enabled) this.renderer.drawMACD(this.macd,this.ts,w,h);
    if(this.crosshair.active) this.renderer.drawCrosshair(this.crosshair.x,this.crosshair.y);
    this.priceAx.renderPrice(this.ps,h);
    this.timeAx.renderTime(this.ts,this.candles,w);
    this._updatePriceLine();
  }
  _updatePriceLine(){
    if(!this.candles.length) return;
    const last=this.candles[this.candles.length-1];
    const isUp=last.close>=last.open;
    let y=this.ps.toY(last.close,this.ch);
    y=Math.max(0,Math.min(this.ch,y));
    if(!this._plEl) this._plEl=document.getElementById('price-line');
    if(!this._llEl){ this._llEl=document.getElementById('last-price-label'); this._llPriceEl=this._llEl.querySelector('.price'); this._llTimerEl=this._llEl.querySelector('.timer'); }
    const pl=this._plEl, ll=this._llEl;
    const top=(y+PAIRBAR_OFFSET)+'px';
    pl.style.top=top; pl.style.width=this.cw+'px';
    pl.style.color=isUp?CFG.colors.up:CFG.colors.down;
    ll.style.top=top; ll.style.background=isUp?CFG.colors.up:CFG.colors.down;
    this._llPriceEl.textContent=last.close.toFixed(PRICE_DECIMALS);
    const elapsed=(Date.now()/1000+serverOffset)%tfSeconds;
    const rem=Math.max(0,tfSeconds-elapsed);
    const m=Math.floor(rem/60),s=Math.floor(rem%60);
    this._llTimerEl.textContent=(String(m).padStart(2,'0')+':'+String(s).padStart(2,'0'));
  }
}

// ═══════════════════════════════════════════════
//  MODAL MANAGER
// ═══════════════════════════════════════════════
function openModal(id){ document.getElementById(id).classList.add('active'); }
function closeModal(id){ document.getElementById(id).classList.remove('active'); }
document.querySelectorAll('.close-btn[data-close]').forEach(btn=>{
  btn.onclick=()=>closeModal(btn.dataset.close);
});
document.querySelectorAll('.modal-overlay').forEach(mo=>{
  mo.onclick=e=>{ if(e.target===mo) mo.classList.remove('active'); };
});
document.querySelectorAll('.menu-item[data-open]').forEach(item=>{
  item.onclick=()=>{ closeModal('menu-modal'); openModal(item.dataset.open); };
});
// Generic binder for topbar / tool-cluster buttons using data-open
function showInfoToast(msg){
  let toast=document.getElementById('rx-toast');
  if(!toast){
    toast=document.createElement('div'); toast.id='rx-toast';
    toast.style.cssText='position:fixed;bottom:80px;right:20px;padding:12px 18px;border-radius:12px;font-weight:bold;font-size:13px;z-index:9999;transition:.4s;opacity:0;backdrop-filter:blur(12px);border:1px solid rgba(0,255,234,.4)';
    document.body.appendChild(toast);
  }
  toast.style.background='rgba(0,255,234,.12)';
  toast.style.color='#00ffea';
  toast.textContent=msg;
  toast.style.opacity='1';
  clearTimeout(toast._t);
  toast._t=setTimeout(()=>toast.style.opacity='0',2500);
}
document.getElementById('tools-btn').onclick=(e)=>{
  e.stopPropagation();
  document.getElementById('tools-panel').classList.toggle('active');
};
document.addEventListener('click',e=>{
  const panel=document.getElementById('tools-panel');
  if(panel.classList.contains('active') && !panel.contains(e.target) && e.target.id!=='tools-btn'){
    panel.classList.remove('active');
  }
});
document.querySelectorAll('.draw-tool-btn[data-tool]').forEach(btn=>{
  btn.onclick=()=>{
    const tool=btn.dataset.tool;
    const alreadyActive=btn.classList.contains('active');
    document.querySelectorAll('.draw-tool-btn').forEach(b=>b.classList.remove('active'));
    if(alreadyActive){ chart.draw.setTool(null); }
    else { btn.classList.add('active'); chart.draw.setTool(tool); }
    document.getElementById('tools-panel').classList.remove('active');
    showInfoToast(alreadyActive?'Tool deselected':('✏️ '+btn.querySelector('.dt-label').textContent+' — click chart to place'));
  };
});
document.getElementById('theme-toggle-btn').onclick=()=>{
  applyTheme(document.documentElement.dataset.theme==='light' ? 'dark' : 'light');
};
document.getElementById('draw-color').oninput=e=>{ CFG.draw.color=e.target.value; };
document.getElementById('draw-clear').onclick=()=>{
  chart.draw.clearAll();
  document.getElementById('tools-panel').classList.remove('active');
  showInfoToast('🗑 All drawings removed');
};

// ═══════════════════════════════════════════════
//  FLOATING PER-DRAWING TOOLBAR (TradingView style)
// ═══════════════════════════════════════════════
const dtToolbar    = document.getElementById('dt-toolbar');
const dtColorIn    = document.getElementById('dtb-color');
const dtColorSw    = document.getElementById('dtb-color-swatch');
const dtStyleBtn   = document.getElementById('dtb-style-btn');
const dtStylePrev  = document.getElementById('dtb-style-preview');
const dtStyleMenu  = document.getElementById('dtb-style-menu');
const dtLockBtn    = document.getElementById('dtb-lock');

function dtToolbarPosition(d){
  if(!d){ dtToolbar.classList.remove('active'); dtStyleMenu.classList.remove('active'); return; }
  const a = chart.draw._toXY(d.p1), b = chart.draw._toXY(d.p2);
  const x0=Math.min(a.x,b.x), x1=Math.max(a.x,b.x);
  const yBottom = d.type==='hline' ? a.y : Math.max(a.y,b.y);
  const left = chart.mainCv.offsetLeft + (x0+x1)/2;
  const top  = chart.mainCv.offsetTop + yBottom;
  dtToolbar.style.left = left+'px';
  dtToolbar.style.top  = top+'px';
  dtToolbar.classList.add('active');
  dtColorSw.style.background = d.color;
  dtColorIn.value = d.color;
  const style = d.lineStyle||'solid';
  dtStylePrev.className = 'dtb-style-line '+style;
  dtLockBtn.textContent = d.locked ? '🔒' : '🔓';
  document.querySelectorAll('.dtb-style-opt').forEach(o=>o.classList.toggle('active', o.dataset.style===style));
}

dtColorIn.oninput = e=>{
  chart.draw.setSelectedColor(e.target.value);
  dtColorSw.style.background = e.target.value;
  const d=chart.draw.getSelected(); if(d) dtToolbarPosition(d);
};
dtStyleBtn.onclick = e=>{ e.stopPropagation(); dtStyleMenu.classList.toggle('active'); };
document.querySelectorAll('.dtb-style-opt').forEach(opt=>{
  opt.onclick = e=>{
    e.stopPropagation();
    const style=opt.dataset.style;
    chart.draw.setSelectedStyle(style);
    dtStylePrev.className = 'dtb-style-line '+style;
    document.querySelectorAll('.dtb-style-opt').forEach(o=>o.classList.toggle('active', o===opt));
    dtStyleMenu.classList.remove('active');
  };
});
document.getElementById('dtb-copy').onclick = e=>{
  e.stopPropagation();
  chart.draw.duplicateSelected();
  const d=chart.draw.getSelected(); if(d) dtToolbarPosition(d);
  showInfoToast('⧉ Drawing duplicated');
};
dtLockBtn.onclick = e=>{
  e.stopPropagation();
  chart.draw.toggleLockSelected();
  const d=chart.draw.getSelected();
  if(d){ dtLockBtn.textContent = d.locked?'🔒':'🔓'; showInfoToast(d.locked?'🔒 Drawing locked':'🔓 Drawing unlocked'); }
};
document.getElementById('dtb-delete').onclick = e=>{
  e.stopPropagation();
  chart.draw.deleteSelected();
  dtToolbar.classList.remove('active');
  showInfoToast('🗑 Drawing removed');
};
// Drag-handle: move the whole toolbar+drawing together via the body handle
document.getElementById('dtb-drag').addEventListener('mousedown', e=>{
  e.stopPropagation();
  const d=chart.draw.getSelected(); if(!d||d.locked) return;
  const r=chart.mainCv.getBoundingClientRect();
  chart.draw._dragHandle='body';
  chart.draw._dragStart=chart.draw._toPoint(e.clientX-r.left, e.clientY-r.top);
  chart.draw._dragOrig=JSON.parse(JSON.stringify(d));
});
// Close style menu when clicking elsewhere
document.addEventListener('click',e=>{
  if(!dtStyleBtn.contains(e.target)) dtStyleMenu.classList.remove('active');
});
// Wires the toolbar to the live chart instance — called once `chart` exists (see INIT section below)
function initDrawingToolbar(){
  chart.draw.onSelectionChange = (d)=> dtToolbarPosition(d);
}

document.querySelectorAll('.tb-icon-btn[data-open], .tc-btn[data-open]').forEach(btn=>{
  btn.onclick=()=>{
    const id=btn.dataset.open;
    if(id==='indicators-modal') buildIndicatorsList();
    if(id==='symbols-modal') renderSymbols();
    if(id==='settings-modal') initWallpaperModalState();
    openModal(id);
  };
});
document.getElementById('menu-button').onclick=()=>openModal('menu-modal');
document.getElementById('openMenuBtn').onclick=()=>openModal('menu-modal');
document.querySelector('.menu-item[data-open="settings-modal"]').addEventListener('click',initWallpaperModalState);

// ═══════════════════════════════════════════════
//  TOOL CLUSTER  (video-style bottom-right icons)
// ═══════════════════════════════════════════════
document.getElementById('tc-zoom-in').onclick=()=>{ chart.ts.zoom(1.25,chart.cw/2,chart.cw); chart.psDirty=true; chart.dirty=true; };
document.getElementById('tc-zoom-out').onclick=()=>{ chart.ts.zoom(0.8,chart.cw/2,chart.cw); chart.psDirty=true; chart.dirty=true; };
document.getElementById('tc-prev').onclick=()=>{ chart.autoScroll=false; chart.ts.scroll(chart.ts.spacing*5); chart.psDirty=true; chart.dirty=true; };
document.getElementById('tc-next').onclick=()=>{ chart.autoScroll=false; chart.ts.scroll(-chart.ts.spacing*5); chart.psDirty=true; chart.dirty=true; };
document.getElementById('tc-reset').onclick=()=>{ chart.autoScroll=true; chart.ts.spacing=CFG.barSpacing; chart._stickRight(); chart.psDirty=true; chart.dirty=true; };
document.getElementById('tc-fullscreen').onclick=()=>{
  if(!document.fullscreenElement) document.documentElement.requestFullscreen().catch(()=>{});
  else document.exitFullscreen();
};
function captureChartImage(cb){
  // Render at 2x supersampling for crisp HD screenshots regardless of device pixel ratio
  const scale=2;
  const tmp=document.createElement('canvas');
  tmp.width=chart.container.clientWidth*scale; tmp.height=chart.container.clientHeight*scale;
  const tctx=tmp.getContext('2d');
  tctx.imageSmoothingEnabled=true; tctx.imageSmoothingQuality='high';
  tctx.fillStyle=CFG.colors.bg; tctx.fillRect(0,0,tmp.width,tmp.height);
  tctx.drawImage(chart.mainCv,0,PAIRBAR_OFFSET*scale,chart.mainCv.width*(scale/chart.renderer.dpr),chart.mainCv.height*(scale/chart.renderer.dpr));
  tctx.drawImage(chart.priceCv,tmp.width-65*scale,PAIRBAR_OFFSET*scale,chart.priceCv.width*(scale/chart.priceAx.dpr),chart.priceCv.height*(scale/chart.priceAx.dpr));
  tctx.drawImage(chart.timeCv,0,tmp.height-30*scale,chart.timeCv.width*(scale/chart.timeAx.dpr),chart.timeCv.height*(scale/chart.timeAx.dpr));
  cb(tmp);
}
document.getElementById('tc-screenshot').onclick=()=>{
  captureChartImage(tmp=>{
    tmp.toBlob(blob=>{
      const url=URL.createObjectURL(blob);
      window.open(url,'_blank');
    },'image/png',1.0);
  });
};
document.getElementById('tc-download').onclick=()=>{
  captureChartImage(tmp=>{
    const a=document.createElement('a');
    a.download=currentAsset.replace(/[^\w]+/g,'_')+'_'+currentTimeframe+'_HD.png';
    a.href=tmp.toDataURL('image/png',1.0);
    a.click();
  });
};

// ═══════════════════════════════════════════════
//  REPLAY MODE (basic bar-by-bar playback)
// ═══════════════════════════════════════════════
const REPLAY = { active:false, playing:false, idx:0, fullCandles:null, timer:null, speed:1 };
document.getElementById('replay-btn').onclick=()=>{
  if(!chart.candles.length) return;
  REPLAY.active=true; REPLAY.playing=false; REPLAY.fullCandles=chart.candles.slice();
  REPLAY.idx=Math.max(10,chart.candles.length-50);
  document.getElementById('replay-bar').classList.add('active');
  document.getElementById('rp-play').textContent='▶';
  chart.autoScroll=false;
  chart.setCandles(REPLAY.fullCandles.slice(0,REPLAY.idx),true);
};
function replayStep(n){
  if(!REPLAY.active||!REPLAY.fullCandles) return;
  REPLAY.idx=Math.max(1,Math.min(REPLAY.fullCandles.length,REPLAY.idx+n));
  chart.setCandles(REPLAY.fullCandles.slice(0,REPLAY.idx),false);
  chart._stickRight(); chart.psDirty=true; chart.dirty=true;
}
document.getElementById('rp-step-back').onclick=()=>replayStep(-1);
document.getElementById('rp-step-fwd').onclick=()=>replayStep(1);
document.getElementById('rp-play').onclick=function(){
  REPLAY.playing=!REPLAY.playing;
  this.textContent=REPLAY.playing?'⏸':'▶';
  if(REPLAY.playing){
    REPLAY.timer=setInterval(()=>{
      if(REPLAY.idx>=REPLAY.fullCandles.length){ REPLAY.playing=false; document.getElementById('rp-play').textContent='▶'; clearInterval(REPLAY.timer); return; }
      replayStep(1);
    },700/REPLAY.speed);
  } else clearInterval(REPLAY.timer);
};
document.getElementById('rp-speed').onclick=()=>{
  REPLAY.speed = REPLAY.speed>=4 ? 1 : REPLAY.speed*2;
  document.getElementById('rp-speed').textContent=REPLAY.speed+'x';
  if(REPLAY.playing){ clearInterval(REPLAY.timer); document.getElementById('rp-play').onclick(); document.getElementById('rp-play').onclick(); }
};
document.getElementById('rp-exit').onclick=()=>{
  clearInterval(REPLAY.timer);
  REPLAY.active=false; REPLAY.playing=false;
  document.getElementById('replay-bar').classList.remove('active');
  chart.autoScroll=true;
  if(REPLAY.fullCandles) chart.setCandles(REPLAY.fullCandles,true);
};

function applyMASettings(){
  CFG.ma.period=parseInt(document.getElementById('ma-period-inp').value);
  CFG.ma.color=document.getElementById('ma-color-inp').value;
  chart._calcMA(); chart.dirty=true;
  closeModal('ma-settings-modal');
}
function applyBBSettings(){
  CFG.bb.period=parseInt(document.getElementById('bb-period-inp').value);
  CFG.bb.mult=parseFloat(document.getElementById('bb-mult-inp').value);
  CFG.bb.color=document.getElementById('bb-color-inp').value;
  chart._calcBB(); chart.dirty=true;
  closeModal('bb-settings-modal');
}
function applyRSISettings(){
  CFG.rsi.period=parseInt(document.getElementById('rsi-period-inp').value);
  CFG.rsi.color=document.getElementById('rsi-color-inp').value;
  chart._calcRSI(); chart.dirty=true;
  closeModal('rsi-settings-modal');
}
function applyMACDSettings(){
  CFG.macd.fast=parseInt(document.getElementById('macd-fast-inp').value);
  CFG.macd.slow=parseInt(document.getElementById('macd-slow-inp').value);
  CFG.macd.signal=parseInt(document.getElementById('macd-signal-inp').value);
  chart._calcMACD(); chart.dirty=true;
  closeModal('macd-settings-modal');
}
function applyVolumeSettings(){
  CFG.volume.heightPct=parseInt(document.getElementById('vol-height-inp').value)/100;
  chart.dirty=true;
  closeModal('vol-settings-modal');
}
function applyCandleColors(){
  const up=document.getElementById('c-up').value;
  const dn=document.getElementById('c-down').value;
  const bg=document.getElementById('c-bg').value;
  CFG.colors.up=up; CFG.colors.down=dn; CFG.colors.bg=bg;
  const colors={upColor:up,downColor:dn,borderUpColor:up,borderDownColor:dn,wickUpColor:up,wickDownColor:dn};
  eel.apply_candle_colors(colors)();
  chart.dirty=true;
  closeModal('settings-modal');
}

// ═══════════════════════════════════════════════
//  WALLPAPER  (upload via file picker or drag-and-drop,
//  applied as the full chart background, persisted on disk,
//  with zoom in/out + drag-to-pan framing)
// ═══════════════════════════════════════════════
const FIT_TO_CSS = {
  cover:   { size:'cover',   repeat:'no-repeat' },
  contain: { size:'contain', repeat:'no-repeat' },
  stretch: { size:'100% 100%', repeat:'no-repeat' },
  tile:    { size:'auto',    repeat:'repeat' },
};

// Builds a background-size string that combines the chosen fit mode with the zoom level.
// 'cover'/'contain' scale relative to 100%; 'stretch' scales both axes; 'tile' scales the tile unit.
function wpBackgroundSize(fitKey, zoomPct){
  if(fitKey==='stretch') return `${zoomPct}% ${zoomPct}%`;
  if(fitKey==='tile')    return `${Math.max(10,zoomPct)}% auto`;
  // cover / contain: CSS doesn't support scaling these keywords directly, so approximate
  // zoom by blending toward an explicit percentage size once zoom deviates from 100%.
  if(zoomPct===100) return fitKey==='contain' ? 'contain' : 'cover';
  return `${zoomPct}% ${zoomPct}%`;
}

function renderWallpaperLayer(){
  const layer=document.getElementById('wp-layer');
  if(!WALLPAPER.active || !WALLPAPER.dataUrl){
    layer.classList.remove('active');
    layer.style.backgroundImage='none';
    return;
  }
  const fit=FIT_TO_CSS[WALLPAPER.fit]||FIT_TO_CSS.cover;
  const zoomPct=Math.round((WALLPAPER.zoom||1)*100);
  layer.style.backgroundImage=`url("${WALLPAPER.dataUrl}")`;
  layer.style.backgroundSize=wpBackgroundSize(WALLPAPER.fit, zoomPct);
  layer.style.backgroundRepeat=fit.repeat;
  layer.style.backgroundPosition=`${50+(WALLPAPER.panX||0)}% ${50+(WALLPAPER.panY||0)}%`;
  layer.style.opacity=String(WALLPAPER.opacity);
  layer.style.filter=WALLPAPER.blur>0?`blur(${WALLPAPER.blur}px)`:'none';
  layer.classList.add('active');
  chart.dirty=true;
}

function loadWallpaperFile(file){
  if(!file || !file.type.startsWith('image/')){
    showInfoToast('⚠️ Please choose an image file');
    return;
  }
  const reader=new FileReader();
  reader.onload=()=>{
    WALLPAPER.pendingDataUrl=reader.result;
    // Reset zoom/pan whenever a brand-new image is staged so framing starts centered
    WALLPAPER.zoom=1.0; WALLPAPER.panX=0; WALLPAPER.panY=0;
    const wrap=document.getElementById('wp-preview-wrap');
    const empty=document.getElementById('wp-empty-state');
    document.getElementById('wp-preview').src=reader.result;
    wrap.style.display='block'; empty.style.display='none';
    document.getElementById('wp-controls').style.display='block';
    document.getElementById('wp-blur-group').style.display='block';
    document.getElementById('wp-zoom-group').style.display='block';
    document.getElementById('wp-fit-group').style.display='block';
    document.getElementById('wp-remove-btn').style.display='inline-block';
    document.getElementById('wp-zoom').value=100;
    document.getElementById('wp-zoom-lbl').textContent='100%';
    updatePreviewTransform();
    previewWallpaperLive();
  };
  reader.readAsDataURL(file);
}

document.getElementById('wp-dropzone').addEventListener('click',()=>{
  document.getElementById('wp-file-input').click();
});
document.getElementById('wp-file-input').addEventListener('change',e=>{
  if(e.target.files&&e.target.files[0]) loadWallpaperFile(e.target.files[0]);
});
['dragenter','dragover'].forEach(evt=>{
  document.getElementById('wp-dropzone').addEventListener(evt,e=>{
    e.preventDefault(); e.stopPropagation();
    document.getElementById('wp-dropzone').classList.add('dragover');
  });
});
['dragleave','drop'].forEach(evt=>{
  document.getElementById('wp-dropzone').addEventListener(evt,e=>{
    e.preventDefault(); e.stopPropagation();
    document.getElementById('wp-dropzone').classList.remove('dragover');
  });
});
document.getElementById('wp-dropzone').addEventListener('drop',e=>{
  const file=e.dataTransfer&&e.dataTransfer.files&&e.dataTransfer.files[0];
  if(file) loadWallpaperFile(file);
});
// Drag-and-drop directly onto the chart itself, not just the settings modal
chart_container_dragdrop_init();
function chart_container_dragdrop_init(){
  const cc=document.getElementById('chart-container');
  ['dragenter','dragover'].forEach(evt=>{
    cc.addEventListener(evt,e=>{
      if(e.dataTransfer && Array.from(e.dataTransfer.types||[]).includes('Files')){
        e.preventDefault();
      }
    });
  });
  cc.addEventListener('drop',e=>{
    const file=e.dataTransfer&&e.dataTransfer.files&&e.dataTransfer.files[0];
    if(file && file.type.startsWith('image/')){
      e.preventDefault();
      loadWallpaperFile(file);
      openModal('settings-modal');
      showInfoToast('🖼️ Image loaded — adjust & click Apply Wallpaper');
    }
  });
}

// ── Zoom in/out buttons + slider ──
function wpSetZoomPct(pct){
  pct=Math.max(50,Math.min(400,Math.round(pct)));
  document.getElementById('wp-zoom').value=pct;
  document.getElementById('wp-zoom-lbl').textContent=pct+'%';
  updatePreviewTransform();
  previewWallpaperLive();
}
document.getElementById('wp-zoom-in-btn').addEventListener('click',()=>{
  wpSetZoomPct(parseInt(document.getElementById('wp-zoom').value)+10);
});
document.getElementById('wp-zoom-out-btn').addEventListener('click',()=>{
  wpSetZoomPct(parseInt(document.getElementById('wp-zoom').value)-10);
});
document.getElementById('wp-zoom-reset-btn').addEventListener('click',()=>{
  WALLPAPER.panX=0; WALLPAPER.panY=0;
  wpSetZoomPct(100);
});
// Mouse wheel over the preview also zooms, for quick framing
document.getElementById('wp-preview-wrap').addEventListener('wheel',e=>{
  e.preventDefault();
  wpSetZoomPct(parseInt(document.getElementById('wp-zoom').value)+(e.deltaY<0?8:-8));
},{passive:false});

// ── Drag-to-pan on the preview thumbnail ──
let _wpDragging=false, _wpDragStart={x:0,y:0}, _wpPanStart={x:0,y:0};
const wpPreviewWrap=document.getElementById('wp-preview-wrap');
wpPreviewWrap.addEventListener('mousedown',e=>{
  _wpDragging=true;
  wpPreviewWrap.classList.add('panning');
  _wpDragStart={x:e.clientX,y:e.clientY};
  _wpPanStart={x:WALLPAPER.panX||0,y:WALLPAPER.panY||0};
});
window.addEventListener('mousemove',e=>{
  if(!_wpDragging) return;
  const rect=wpPreviewWrap.getBoundingClientRect();
  // Convert pixel drag delta to a percentage of the preview box, inverted so the image
  // follows the cursor naturally (drag right = image moves right).
  const dxPct=((e.clientX-_wpDragStart.x)/rect.width)*100;
  const dyPct=((e.clientY-_wpDragStart.y)/rect.height)*100;
  WALLPAPER.panX=Math.max(-50,Math.min(50,_wpPanStart.x+dxPct));
  WALLPAPER.panY=Math.max(-50,Math.min(50,_wpPanStart.y+dyPct));
  updatePreviewTransform();
  previewWallpaperLive();
});
window.addEventListener('mouseup',()=>{
  if(_wpDragging){ _wpDragging=false; wpPreviewWrap.classList.remove('panning'); }
});
// Touch support for the preview drag (mobile)
wpPreviewWrap.addEventListener('touchstart',e=>{
  if(!e.touches||!e.touches[0]) return;
  _wpDragging=true;
  _wpDragStart={x:e.touches[0].clientX,y:e.touches[0].clientY};
  _wpPanStart={x:WALLPAPER.panX||0,y:WALLPAPER.panY||0};
},{passive:true});
wpPreviewWrap.addEventListener('touchmove',e=>{
  if(!_wpDragging||!e.touches||!e.touches[0]) return;
  const rect=wpPreviewWrap.getBoundingClientRect();
  const dxPct=((e.touches[0].clientX-_wpDragStart.x)/rect.width)*100;
  const dyPct=((e.touches[0].clientY-_wpDragStart.y)/rect.height)*100;
  WALLPAPER.panX=Math.max(-50,Math.min(50,_wpPanStart.x+dxPct));
  WALLPAPER.panY=Math.max(-50,Math.min(50,_wpPanStart.y+dyPct));
  updatePreviewTransform();
  previewWallpaperLive();
},{passive:true});
wpPreviewWrap.addEventListener('touchend',()=>{ _wpDragging=false; });

// Applies the current zoom/pan to the small <img> preview inside the modal so what you see
// there matches what will render on the actual chart background.
function updatePreviewTransform(){
  const img=document.getElementById('wp-preview');
  const zoomPct=parseInt(document.getElementById('wp-zoom').value)||100;
  const scale=zoomPct/100;
  // panX/panY are stored as % of layer size; translate them into pixel-ish % offsets
  // relative to the preview box, then recentre with translate(-50%,-50%).
  const tx=-(WALLPAPER.panX||0);
  const ty=-(WALLPAPER.panY||0);
  img.style.width='100%';
  img.style.height='100%';
  img.style.objectFit='cover';
  img.style.transform=`translate(-50%,-50%) translate(${tx}%, ${ty}%) scale(${scale})`;
}

function previewWallpaperLive(){
  // Live-preview opacity/blur/fit/zoom/pan changes against whichever image is staged
  // (pending upload or the already-applied one) without writing to disk yet.
  const src=WALLPAPER.pendingDataUrl||WALLPAPER.dataUrl;
  if(!src) return;
  const layer=document.getElementById('wp-layer');
  const fitKey=document.getElementById('wp-fit').value;
  const fit=FIT_TO_CSS[fitKey]||FIT_TO_CSS.cover;
  const zoomPct=parseInt(document.getElementById('wp-zoom').value)||100;
  layer.style.backgroundImage=`url("${src}")`;
  layer.style.backgroundSize=wpBackgroundSize(fitKey, zoomPct);
  layer.style.backgroundRepeat=fit.repeat;
  layer.style.backgroundPosition=`${50+(WALLPAPER.panX||0)}% ${50+(WALLPAPER.panY||0)}%`;
  layer.style.opacity=String(parseInt(document.getElementById('wp-opacity').value)/100);
  const blurVal=parseInt(document.getElementById('wp-blur').value);
  layer.style.filter=blurVal>0?`blur(${blurVal}px)`:'none';
  layer.classList.add('active');
}

function applyWallpaper(){
  const src=WALLPAPER.pendingDataUrl||WALLPAPER.dataUrl;
  if(!src){
    showInfoToast('⚠️ Choose an image first');
    return;
  }
  const opacity=parseInt(document.getElementById('wp-opacity').value)/100;
  const blur=parseInt(document.getElementById('wp-blur').value);
  const fit=document.getElementById('wp-fit').value;
  const zoom=(parseInt(document.getElementById('wp-zoom').value)||100)/100;
  WALLPAPER.opacity=opacity; WALLPAPER.blur=blur; WALLPAPER.fit=fit; WALLPAPER.zoom=zoom;
  WALLPAPER.active=true;
  const wpPayload={enabled:true, opacity, blur, fit, zoom, pan_x:WALLPAPER.panX||0, pan_y:WALLPAPER.panY||0};
  // Only re-upload bytes to disk if a new file was staged; otherwise just push settings
  if(WALLPAPER.pendingDataUrl){
    eel.set_wallpaper(WALLPAPER.pendingDataUrl, opacity, blur, fit, zoom, WALLPAPER.panX||0, WALLPAPER.panY||0)(res=>{
      if(res && res.ok){
        WALLPAPER.dataUrl=WALLPAPER.pendingDataUrl;
        WALLPAPER.pendingDataUrl=null;
        renderWallpaperLayer();
        showInfoToast('🖼️ Wallpaper applied & saved');
      } else {
        showInfoToast('⚠️ '+((res&&res.error)||'Failed to save wallpaper'));
      }
    });
  } else {
    eel.update_wallpaper_settings(wpPayload)();
    renderWallpaperLayer();
    showInfoToast('🖼️ Wallpaper updated');
  }
  closeModal('settings-modal');
}

function removeWallpaper(){
  WALLPAPER.active=false; WALLPAPER.dataUrl=''; WALLPAPER.pendingDataUrl=null;
  WALLPAPER.zoom=1.0; WALLPAPER.panX=0; WALLPAPER.panY=0;
  eel.clear_wallpaper()();
  renderWallpaperLayer();
  document.getElementById('wp-preview-wrap').style.display='none';
  document.getElementById('wp-empty-state').style.display='flex';
  document.getElementById('wp-controls').style.display='none';
  document.getElementById('wp-blur-group').style.display='none';
  document.getElementById('wp-zoom-group').style.display='none';
  document.getElementById('wp-fit-group').style.display='none';
  document.getElementById('wp-remove-btn').style.display='none';
  document.getElementById('wp-file-input').value='';
  document.getElementById('wp-zoom').value=100;
  document.getElementById('wp-zoom-lbl').textContent='100%';
  showInfoToast('🗑 Wallpaper removed');
}

function initWallpaperModalState(){
  document.getElementById('chart-type-inp').value = CFG.chartType;
  // Reflect currently-applied wallpaper into the modal controls when opened, so settings
  // shown match what's live rather than resetting to defaults each time.
  if(WALLPAPER.active && WALLPAPER.dataUrl){
    document.getElementById('wp-preview').src=WALLPAPER.dataUrl;
    document.getElementById('wp-preview-wrap').style.display='block';
    document.getElementById('wp-empty-state').style.display='none';
    document.getElementById('wp-controls').style.display='block';
    document.getElementById('wp-blur-group').style.display='block';
    document.getElementById('wp-zoom-group').style.display='block';
    document.getElementById('wp-fit-group').style.display='block';
    document.getElementById('wp-remove-btn').style.display='inline-block';
    document.getElementById('wp-opacity').value=Math.round(WALLPAPER.opacity*100);
    document.getElementById('wp-opacity-lbl').textContent=Math.round(WALLPAPER.opacity*100)+'%';
    document.getElementById('wp-blur').value=WALLPAPER.blur;
    document.getElementById('wp-blur-lbl').textContent=WALLPAPER.blur+'px';
    document.getElementById('wp-fit').value=WALLPAPER.fit;
    const zoomPct=Math.round((WALLPAPER.zoom||1)*100);
    document.getElementById('wp-zoom').value=zoomPct;
    document.getElementById('wp-zoom-lbl').textContent=zoomPct+'%';
    updatePreviewTransform();
  }
}

function applySweepSettings(){
  const settings={
    enabled: LIQUIDITY_SETTINGS.enabled,
    swing_len: parseInt(document.getElementById('sw-swing').value),
    zone_pad: parseFloat(document.getElementById('sw-pad').value),
    max_zones: parseInt(document.getElementById('sw-max').value),
    zone_expiry: parseInt(document.getElementById('sw-expiry').value),
    min_dist: parseFloat(document.getElementById('sw-dist').value),
    sweep_bars: parseInt(document.getElementById('sw-bars').value),
    filt_vol: document.getElementById('sw-vol').checked,
    filt_wick: document.getElementById('sw-wick').checked,
    bull_color: document.getElementById('sw-color-bull').value,
    bear_color: document.getElementById('sw-color-bear').value,
    signal_color: document.getElementById('sw-color-signal').value,
  };
  Object.assign(LIQUIDITY_SETTINGS, settings);
  CFG.sweep.enabled = settings.enabled;
  CFG.sweep.bullColor = settings.bull_color;
  CFG.sweep.bearColor = settings.bear_color;
  CFG.sweep.signalColor = settings.signal_color;
  eel.update_liquidity_settings(settings)();
  chart.dirty=true;
  closeModal('sw-settings-modal');
}

function populateSweepSettingsModal(){
  const s=LIQUIDITY_SETTINGS;
  document.getElementById('sw-swing').value=s.swing_len;
  document.getElementById('sw-swing-lbl').textContent=s.swing_len;
  document.getElementById('sw-pad').value=s.zone_pad;
  document.getElementById('sw-pad-lbl').textContent=s.zone_pad;
  document.getElementById('sw-max').value=s.max_zones;
  document.getElementById('sw-max-lbl').textContent=s.max_zones;
  document.getElementById('sw-expiry').value=s.zone_expiry;
  document.getElementById('sw-expiry-lbl').textContent=s.zone_expiry;
  document.getElementById('sw-dist').value=s.min_dist;
  document.getElementById('sw-dist-lbl').textContent=s.min_dist;
  document.getElementById('sw-bars').value=s.sweep_bars;
  document.getElementById('sw-bars-lbl').textContent=s.sweep_bars;
  document.getElementById('sw-vol').checked=!!s.filt_vol;
  document.getElementById('sw-wick').checked=!!s.filt_wick;
  document.getElementById('sw-color-bull').value=s.bull_color||CFG.sweep.bullColor;
  document.getElementById('sw-color-bear').value=s.bear_color||CFG.sweep.bearColor;
  document.getElementById('sw-color-signal').value=s.signal_color||CFG.sweep.signalColor;
}

function applySMCSettings(){
  const settings={
    enabled: SMC_SETTINGS.enabled,
    swing_len: parseInt(document.getElementById('smc-swing').value),
    ob_last: parseInt(document.getElementById('smc-last').value),
    ob_mode: document.getElementById('smc-ob-mode').value,
    mitigation: document.getElementById('smc-mitigation').value,
    show_breakers: document.getElementById('smc-breakers').checked,
    overlap_filter: document.getElementById('smc-overlap').checked,
    ob3d_enabled: document.getElementById('smc-3d-enabled').checked,
    ob3d_depth: parseInt(document.getElementById('smc-depth').value),
    ob3d_angle: parseInt(document.getElementById('smc-angle').value),
    fvg_enabled: document.getElementById('smc-fvg-enabled').checked,
    fvg_last: parseInt(document.getElementById('smc-fvg-last').value),
    fvg_threshold: parseFloat(document.getElementById('smc-fvg-thresh').value),
    bull_color: document.getElementById('smc-color-bull').value,
    bear_color: document.getElementById('smc-color-bear').value,
    fvg_bull_color: document.getElementById('smc-color-fvg-bull').value,
    fvg_bear_color: document.getElementById('smc-color-fvg-bear').value,
  };
  Object.assign(SMC_SETTINGS, settings);
  CFG.smc.enabled = settings.enabled;
  CFG.smc.ob3dEnabled = settings.ob3d_enabled;
  CFG.smc.ob3dDepth = settings.ob3d_depth;
  CFG.smc.ob3dAngle = settings.ob3d_angle;
  CFG.smc.bullColor = settings.bull_color;
  CFG.smc.bearColor = settings.bear_color;
  CFG.smc.fvgBullColor = settings.fvg_bull_color;
  CFG.smc.fvgBearColor = settings.fvg_bear_color;
  eel.update_smc_settings(settings)();
  chart.dirty=true;
  closeModal('smc-settings-modal');
}

function populateSMCSettingsModal(){
  const s=SMC_SETTINGS;
  document.getElementById('smc-swing').value=s.swing_len;
  document.getElementById('smc-swing-lbl').textContent=s.swing_len;
  document.getElementById('smc-last').value=s.ob_last;
  document.getElementById('smc-last-lbl').textContent=s.ob_last;
  document.getElementById('smc-ob-mode').value=s.ob_mode;
  document.getElementById('smc-mitigation').value=s.mitigation;
  document.getElementById('smc-breakers').checked=!!s.show_breakers;
  document.getElementById('smc-overlap').checked=!!s.overlap_filter;
  document.getElementById('smc-3d-enabled').checked=!!s.ob3d_enabled;
  document.getElementById('smc-depth').value=s.ob3d_depth;
  document.getElementById('smc-depth-lbl').textContent=s.ob3d_depth;
  document.getElementById('smc-angle').value=s.ob3d_angle;
  document.getElementById('smc-angle-lbl').textContent=s.ob3d_angle;
  document.getElementById('smc-fvg-enabled').checked=!!s.fvg_enabled;
  document.getElementById('smc-fvg-last').value=s.fvg_last;
  document.getElementById('smc-fvg-last-lbl').textContent=s.fvg_last;
  document.getElementById('smc-fvg-thresh').value=s.fvg_threshold;
  document.getElementById('smc-fvg-thresh-lbl').textContent=s.fvg_threshold;
  document.getElementById('smc-color-bull').value=s.bull_color||CFG.smc.bullColor;
  document.getElementById('smc-color-bear').value=s.bear_color||CFG.smc.bearColor;
  document.getElementById('smc-color-fvg-bull').value=s.fvg_bull_color||CFG.smc.fvgBullColor;
  document.getElementById('smc-color-fvg-bear').value=s.fvg_bear_color||CFG.smc.fvgBearColor;
}

function applyXRaySettings(){
  const settings={
    enabled: XRAY_SETTINGS.enabled,
    trend_period: parseInt(document.getElementById('xr-period').value),
    big_player_mult: parseFloat(document.getElementById('xr-mult').value),
    buy_color: document.getElementById('xr-color-buy').value,
    sell_color: document.getElementById('xr-color-sell').value,
    zone_color: document.getElementById('xr-color-zone').value,
  };
  Object.assign(XRAY_SETTINGS, settings);
  CFG.xray.enabled   = settings.enabled;
  CFG.xray.buyColor  = settings.buy_color;
  CFG.xray.sellColor = settings.sell_color;
  CFG.xray.zoneColor = settings.zone_color;
  eel.update_xray_settings(settings)();
  chart.dirty=true;
  closeModal('xray-settings-modal');
}

function populateXRaySettingsModal(){
  const s=XRAY_SETTINGS;
  document.getElementById('xr-period').value=s.trend_period;
  document.getElementById('xr-period-lbl').textContent=s.trend_period;
  document.getElementById('xr-mult').value=s.big_player_mult;
  document.getElementById('xr-mult-lbl').textContent=s.big_player_mult;
  document.getElementById('xr-color-buy').value=s.buy_color||CFG.xray.buyColor;
  document.getElementById('xr-color-sell').value=s.sell_color||CFG.xray.sellColor;
  document.getElementById('xr-color-zone').value=s.zone_color||CFG.xray.zoneColor;
}

function applyFootprintSettings(){
  const settings={
    enabled: FOOTPRINT_SETTINGS.enabled,
    rows: parseInt(document.getElementById('fp-rows').value),
    min_bar_width: parseInt(document.getElementById('fp-minw').value),
    buy_color: document.getElementById('fp-color-buy').value,
    sell_color: document.getElementById('fp-color-sell').value,
  };
  Object.assign(FOOTPRINT_SETTINGS, settings);
  CFG.footprint.enabled     = settings.enabled;
  CFG.footprint.rows        = settings.rows;
  CFG.footprint.minBarWidth = settings.min_bar_width;
  CFG.footprint.buyColor    = settings.buy_color;
  CFG.footprint.sellColor   = settings.sell_color;
  eel.update_footprint_settings(settings)();
  chart.dirty=true;
  closeModal('footprint-settings-modal');
}

function populateFootprintSettingsModal(){
  const s=FOOTPRINT_SETTINGS;
  document.getElementById('fp-rows').value=s.rows;
  document.getElementById('fp-rows-lbl').textContent=s.rows;
  document.getElementById('fp-minw').value=s.min_bar_width;
  document.getElementById('fp-minw-lbl').textContent=s.min_bar_width;
  document.getElementById('fp-color-buy').value=s.buy_color||CFG.footprint.buyColor;
  document.getElementById('fp-color-sell').value=s.sell_color||CFG.footprint.sellColor;
}

function buildIndicatorsList(){
  const el=document.getElementById('indicators-list');
  el.innerHTML=`
  <div class="ind-item">
    <div class="ind-info"><span class="ind-badge" style="background:#00ffea;color:#000">MA</span><span>Moving Average</span></div>
    <div class="ind-actions">
      <button class="ind-btn" id="ma-settings-btn" title="Settings">⚙️</button>
      <button class="ind-btn ${CFG.ma.enabled?'on':'off'}" id="ma-toggle">👁</button>
    </div>
  </div>
  <div class="ind-item">
    <div class="ind-info"><span class="ind-badge" style="background:#ffaa00;color:#000">SW</span><span>Liquidity Sweep</span></div>
    <div class="ind-actions">
      <button class="ind-btn" id="sw-settings-btn" title="Settings">⚙️</button>
      <button class="ind-btn ${CFG.sweep.enabled?'on':'off'}" id="sw-toggle">👁</button>
    </div>
  </div>
  <div class="ind-item">
    <div class="ind-info"><span class="ind-badge" style="background:#089981;color:#000">OB</span><span>SMC 3D Order Blocks</span></div>
    <div class="ind-actions">
      <button class="ind-btn" id="smc-settings-btn" title="Settings">⚙️</button>
      <button class="ind-btn ${CFG.smc.enabled?'on':'off'}" id="smc-toggle">👁</button>
    </div>
  </div>
  <div class="ind-item">
    <div class="ind-info"><span class="ind-badge" style="background:#6c7a89;color:#fff">VOL</span><span>Volume</span></div>
    <div class="ind-actions">
      <button class="ind-btn" id="vol-settings-btn" title="Settings">⚙️</button>
      <button class="ind-btn ${CFG.volume.enabled?'on':'off'}" id="vol-toggle">👁</button>
    </div>
  </div>
  <div class="ind-item">
    <div class="ind-info"><span class="ind-badge" style="background:#9d7fff;color:#000">BB</span><span>Bollinger Bands</span></div>
    <div class="ind-actions">
      <button class="ind-btn" id="bb-settings-btn" title="Settings">⚙️</button>
      <button class="ind-btn ${CFG.bb.enabled?'on':'off'}" id="bb-toggle">👁</button>
    </div>
  </div>
  <div class="ind-item">
    <div class="ind-info"><span class="ind-badge" style="background:#ffd23f;color:#000">RSI</span><span>Relative Strength Index</span></div>
    <div class="ind-actions">
      <button class="ind-btn" id="rsi-settings-btn" title="Settings">⚙️</button>
      <button class="ind-btn ${CFG.rsi.enabled?'on':'off'}" id="rsi-toggle">👁</button>
    </div>
  </div>
  <div class="ind-item">
    <div class="ind-info"><span class="ind-badge" style="background:#00b4ff;color:#000">MACD</span><span>MACD</span></div>
    <div class="ind-actions">
      <button class="ind-btn" id="macd-settings-btn" title="Settings">⚙️</button>
      <button class="ind-btn ${CFG.macd.enabled?'on':'off'}" id="macd-toggle">👁</button>
    </div>
  </div>
  <div class="ind-item">
    <div class="ind-info"><span class="ind-badge" style="background:#ffd700;color:#000">XR</span><span>X-Ray Vision</span></div>
    <div class="ind-actions">
      <button class="ind-btn" id="xray-settings-btn" title="Settings">⚙️</button>
      <button class="ind-btn ${CFG.xray.enabled?'on':'off'}" id="xray-toggle">👁</button>
    </div>
  </div>
  <div class="ind-item">
    <div class="ind-info"><span class="ind-badge" style="background:#00c853;color:#000">FP</span><span>Volume Footprint</span></div>
    <div class="ind-actions">
      <button class="ind-btn" id="footprint-settings-btn" title="Settings">⚙️</button>
      <button class="ind-btn ${CFG.footprint.enabled?'on':'off'}" id="footprint-toggle">👁</button>
    </div>
  </div>`;

  document.getElementById('ma-settings-btn').onclick=()=>{ closeModal('indicators-modal'); openModal('ma-settings-modal'); };
  document.getElementById('sw-settings-btn').onclick=()=>{ populateSweepSettingsModal(); closeModal('indicators-modal'); openModal('sw-settings-modal'); };
  document.getElementById('smc-settings-btn').onclick=()=>{ populateSMCSettingsModal(); closeModal('indicators-modal'); openModal('smc-settings-modal'); };
  document.getElementById('vol-settings-btn').onclick=()=>{ closeModal('indicators-modal'); openModal('vol-settings-modal'); };
  document.getElementById('bb-settings-btn').onclick=()=>{ closeModal('indicators-modal'); openModal('bb-settings-modal'); };
  document.getElementById('rsi-settings-btn').onclick=()=>{ closeModal('indicators-modal'); openModal('rsi-settings-modal'); };
  document.getElementById('macd-settings-btn').onclick=()=>{ closeModal('indicators-modal'); openModal('macd-settings-modal'); };
  document.getElementById('xray-settings-btn').onclick=()=>{ populateXRaySettingsModal(); closeModal('indicators-modal'); openModal('xray-settings-modal'); };
  document.getElementById('footprint-settings-btn').onclick=()=>{ populateFootprintSettingsModal(); closeModal('indicators-modal'); openModal('footprint-settings-modal'); };
  document.getElementById('ma-toggle').onclick=function(){ CFG.ma.enabled=!CFG.ma.enabled; this.className='ind-btn '+(CFG.ma.enabled?'on':'off'); chart.dirty=true; };
  document.getElementById('vol-toggle').onclick=function(){ CFG.volume.enabled=!CFG.volume.enabled; this.className='ind-btn '+(CFG.volume.enabled?'on':'off'); chart.dirty=true; };
  document.getElementById('bb-toggle').onclick=function(){ CFG.bb.enabled=!CFG.bb.enabled; this.className='ind-btn '+(CFG.bb.enabled?'on':'off'); chart.dirty=true; };
  document.getElementById('rsi-toggle').onclick=function(){ CFG.rsi.enabled=!CFG.rsi.enabled; this.className='ind-btn '+(CFG.rsi.enabled?'on':'off'); chart.dirty=true; };
  document.getElementById('macd-toggle').onclick=function(){ CFG.macd.enabled=!CFG.macd.enabled; this.className='ind-btn '+(CFG.macd.enabled?'on':'off'); chart.dirty=true; };
  document.getElementById('sw-toggle').onclick=function(){
    CFG.sweep.enabled=!CFG.sweep.enabled;
    LIQUIDITY_SETTINGS.enabled=CFG.sweep.enabled;
    this.className='ind-btn '+(CFG.sweep.enabled?'on':'off');
    eel.update_liquidity_settings(LIQUIDITY_SETTINGS)();
    chart.dirty=true;
  };
  document.getElementById('smc-toggle').onclick=function(){
    CFG.smc.enabled=!CFG.smc.enabled;
    SMC_SETTINGS.enabled=CFG.smc.enabled;
    this.className='ind-btn '+(CFG.smc.enabled?'on':'off');
    eel.update_smc_settings(SMC_SETTINGS)();
    chart.dirty=true;
  };
  document.getElementById('xray-toggle').onclick=function(){
    CFG.xray.enabled=!CFG.xray.enabled;
    XRAY_SETTINGS.enabled=CFG.xray.enabled;
    this.className='ind-btn '+(CFG.xray.enabled?'on':'off');
    eel.update_xray_settings(XRAY_SETTINGS)();
    chart.dirty=true;
  };
  document.getElementById('footprint-toggle').onclick=function(){
    CFG.footprint.enabled=!CFG.footprint.enabled;
    FOOTPRINT_SETTINGS.enabled=CFG.footprint.enabled;
    this.className='ind-btn '+(CFG.footprint.enabled?'on':'off');
    eel.update_footprint_settings(FOOTPRINT_SETTINGS)();
    chart.dirty=true;
  };
}
document.querySelector('.menu-item[data-open="indicators-modal"]').addEventListener('click',buildIndicatorsList);

const tfGrid=document.getElementById('tf-grid');
Object.keys(TIMEFRAMES_MAP).forEach(tf=>{
  const b=document.createElement('div');
  b.className='tf-btn'+(tf===currentTimeframe?' active':'');
  b.textContent=tf;
  b.onclick=()=>{
    document.querySelectorAll('.tf-btn').forEach(x=>x.classList.remove('active'));
    b.classList.add('active');
    currentTimeframe=tf; tfSeconds=TIMEFRAMES_MAP[tf]; needsReset=true;
    document.getElementById('tb-tf').textContent=tf;
    eel.change_timeframe(tf)();
    closeModal('tf-modal');
  };
  tfGrid.appendChild(b);
});

function renderSymbols(filter=''){
  const list=document.getElementById('sym-list');
  if(!allCategories){ list.innerHTML='<div class="no-results">Loading…</div>'; return; }
  let all=[];
  Object.values(allCategories).forEach(arr=>all=all.concat(arr));
  const filtered=all.filter(s=>s.toLowerCase().includes(filter.toLowerCase()));
  if(!filtered.length){ list.innerHTML='<div class="no-results">No results found</div>'; return; }
  list.innerHTML='';
  filtered.forEach(s=>{
    const item=document.createElement('div'); item.className='sym-item';
    item.innerHTML='<div class="sym-dot"></div><span class="sym-name">'+s+'</span>';
    item.onclick=()=>{
      addPairTab(s);
      switchToPair(s);
      closeModal('symbols-modal');
    };
    list.appendChild(item);
  });
}
document.getElementById('sym-search').oninput=e=>renderSymbols(e.target.value);
document.querySelector('.menu-item[data-open="symbols-modal"]').addEventListener('click',()=>renderSymbols());

// ═══════════════════════════════════════════════
//  QUOTEX-STYLE PAIR TABS (top strip, instant switch)
// ═══════════════════════════════════════════════
function switchToPair(s){
  if(s===currentAsset){ renderPairTabs(); return; }
  pendingAsset=s;
  currentAsset=s; needsReset=true;
  document.getElementById('tb-asset').textContent=s;
  eel.change_asset(s)();
  renderPairTabs();
}
function addPairTab(s){
  if(!openPairs.includes(s)) openPairs.push(s);
}
function closePairTab(s,e){
  e.stopPropagation();
  const idx=openPairs.indexOf(s);
  if(idx===-1) return;
  openPairs.splice(idx,1);
  if(openPairs.length===0) openPairs.push(s); // never let the strip go empty
  if(s===currentAsset){
    const next=openPairs[Math.max(0,idx-1)] || openPairs[0];
    switchToPair(next);
  } else {
    renderPairTabs();
  }
}
function renderPairTabs(){
  const bar=document.getElementById('pairbar');
  const addBtn=document.getElementById('pairbar-add');
  bar.querySelectorAll('.pair-tab').forEach(t=>t.remove());
  openPairs.forEach(s=>{
    const tab=document.createElement('button');
    tab.className='pair-tab'+(s===currentAsset?' active':'');
    const isOtc=s.includes('OTC');
    const label=isOtc?s.replace(/\s*\(OTC\)/,''):s;
    tab.innerHTML='<span>'+label+'</span>'+(isOtc?'<span class="pt-otc">OTC</span>':'')+
      (openPairs.length>1?'<span class="pt-close">×</span>':'');
    tab.onclick=()=>switchToPair(s);
    const closeEl=tab.querySelector('.pt-close');
    if(closeEl) closeEl.onclick=(e)=>closePairTab(s,e);
    bar.insertBefore(tab,addBtn);
  });
}
document.getElementById('pairbar-add').onclick=()=>{
  openModal('symbols-modal');
  renderSymbols();
};
window.addEventListener('categoriesLoaded',()=>renderPairTabs());
renderPairTabs();

// ═══════════════════════════════════════════════
//  EEL CALLBACKS
// ═══════════════════════════════════════════════
eel.expose(updateChart);
function updateChart(data){
  // Discard a late payload that's for a pair we've already switched away from
  // (e.g. two rapid tab clicks racing — the older request's result arriving
  // after we've already moved on shouldn't be allowed to snap the chart back).
  if(data.asset !== pendingAsset) return;
  currentAsset     = data.asset;
  currentTimeframe = data.timeframe;
  tfSeconds        = data.timeframe_seconds||60;
  serverOffset     = (data.server_time||0)-(Date.now()/1000);
  document.getElementById('tb-asset').textContent=currentAsset;
  document.getElementById('tb-tf').textContent=currentTimeframe;
  document.querySelectorAll('.tf-btn').forEach(x=>{
    x.classList.toggle('active', x.textContent===currentTimeframe);
  });
  if(!openPairs.includes(currentAsset)) openPairs.push(currentAsset);
  renderPairTabs();

  if(data.sweep_zones || data.sweep_signals || data.sweep_stats){
    chart.setSweepData(data);
  }
  if(data.smc_obs || data.smc_fvgs || data.smc_stats){
    chart.setSMCData(data);
  }
  if(data.xray){
    chart.setXRayData(data);
  }

  if(needsReset){
    chart.setCandles(data.candles, true);
    needsReset=false;
  } else if(data.candles&&data.candles.length>0){
    chart.updateLast(data.candles[data.candles.length-1]);
  }
}

eel.expose(updateCandleColors);
function updateCandleColors(colors){
  CFG.colors.up=colors.upColor||'#7ea816';
  CFG.colors.down=colors.downColor||'#e0312b';
  chart.dirty=true;
}

eel.expose(show_alert);
function show_alert(asset,dir,price){
  let toast=document.getElementById('rx-toast');
  if(!toast){
    toast=document.createElement('div'); toast.id='rx-toast';
    toast.style.cssText='position:fixed;bottom:80px;right:20px;padding:12px 18px;border-radius:12px;font-weight:bold;font-size:13px;z-index:9999;transition:.4s;opacity:0;backdrop-filter:blur(12px);border:1px solid rgba(123,0,255,.4)';
    document.body.appendChild(toast);
  }
  toast.style.background=dir==='BUY'?'rgba(0,255,234,.15)':'rgba(255,0,170,.15)';
  toast.style.color=dir==='BUY'?'#00ffea':'#ff00aa';
  toast.textContent='🔥 '+dir+' — '+asset+' @ '+price.toFixed(5);
  toast.style.opacity='1';
  clearTimeout(toast._t);
  toast._t=setTimeout(()=>toast.style.opacity='0',4000);
}

// Separate toast for user-placed price alerts (distinct from BUY/SELL signal toasts above)
function showPriceAlertToast(alert,price){
  let toast=document.getElementById('rx-alert-toast');
  if(!toast){
    toast=document.createElement('div'); toast.id='rx-alert-toast';
    toast.style.cssText='position:fixed;bottom:80px;right:20px;padding:12px 18px;border-radius:12px;font-weight:bold;font-size:13px;z-index:9999;transition:.4s;opacity:0;backdrop-filter:blur(12px);border:1px solid rgba(255,210,63,.5);background:rgba(255,210,63,.15);color:#ffd23f';
    document.body.appendChild(toast);
  }
  toast.textContent='🔔 Price Alert — '+currentAsset+' crossed '+price.toFixed(PRICE_DECIMALS);
  toast.style.opacity='1';
  clearTimeout(toast._t);
  toast._t=setTimeout(()=>toast.style.opacity='0',5000);
}

// ═══════════════════════════════════════════════
//  INIT
// ═══════════════════════════════════════════════
const chart = new RiskyXChart();
initDrawingToolbar();

// ═══════════════════════════════════════════════
//  PRICE ALERTS — double-click the price axis to drop an alert line at that
//  price, single-click an existing line's label to remove it.
// ═══════════════════════════════════════════════
let _alertIdSeq = 1;
chart.priceCv.addEventListener('dblclick', e=>{
  const rect = chart.priceCv.getBoundingClientRect();
  const y = e.clientY - rect.top;
  const price = chart.ps.fromY(y, chart.ch);
  PRICE_ALERTS.push({ id:_alertIdSeq++, price, fired:false });
  chart.dirty = true;
});
chart.priceCv.addEventListener('click', e=>{
  const rect = chart.priceCv.getBoundingClientRect();
  const y = e.clientY - rect.top;
  const clickPrice = chart.ps.fromY(y, chart.ch);
  // Remove whichever alert line is closest, if the click landed within ~1% of the
  // visible price range of it — otherwise a plain click does nothing (dblclick adds).
  const tol = Math.abs(chart.ps.max - chart.ps.min) * 0.015;
  const idx = PRICE_ALERTS.findIndex(a=>Math.abs(a.price-clickPrice)<tol);
  if(idx>=0){ PRICE_ALERTS.splice(idx,1); chart.dirty=true; }
});

eel.get_asset_categories()(cats=>{
  allCategories=cats;
  window.dispatchEvent(new Event('categoriesLoaded'));
});

eel.get_liquidity_settings()(s=>{
  Object.assign(LIQUIDITY_SETTINGS, s);
  CFG.sweep.enabled = s.enabled || false;
  CFG.sweep.bullColor = s.bull_color || CFG.sweep.bullColor;
  CFG.sweep.bearColor = s.bear_color || CFG.sweep.bearColor;
  CFG.sweep.signalColor = s.signal_color || CFG.sweep.signalColor;
});

eel.get_smc_settings()(s=>{
  if(!s) return;
  Object.assign(SMC_SETTINGS, s);
  CFG.smc.enabled      = s.enabled || false;
  CFG.smc.ob3dEnabled   = (s.ob3d_enabled!=null) ? s.ob3d_enabled : CFG.smc.ob3dEnabled;
  CFG.smc.ob3dDepth     = (s.ob3d_depth!=null) ? s.ob3d_depth : CFG.smc.ob3dDepth;
  CFG.smc.ob3dAngle     = (s.ob3d_angle!=null) ? s.ob3d_angle : CFG.smc.ob3dAngle;
  CFG.smc.bullColor     = s.bull_color || CFG.smc.bullColor;
  CFG.smc.bearColor     = s.bear_color || CFG.smc.bearColor;
  CFG.smc.fvgBullColor  = s.fvg_bull_color || CFG.smc.fvgBullColor;
  CFG.smc.fvgBearColor  = s.fvg_bear_color || CFG.smc.fvgBearColor;
  chart.dirty=true;
});

eel.get_xray_settings()(s=>{
  if(!s) return;
  Object.assign(XRAY_SETTINGS, s);
  CFG.xray.enabled    = s.enabled!=null ? s.enabled : CFG.xray.enabled;
  CFG.xray.buyColor   = s.buy_color   || CFG.xray.buyColor;
  CFG.xray.sellColor  = s.sell_color  || CFG.xray.sellColor;
  CFG.xray.zoneColor  = s.zone_color  || CFG.xray.zoneColor;
  chart.dirty=true;
});

eel.get_footprint_settings()(s=>{
  if(!s) return;
  Object.assign(FOOTPRINT_SETTINGS, s);
  CFG.footprint.enabled     = s.enabled!=null ? s.enabled : CFG.footprint.enabled;
  CFG.footprint.rows        = s.rows!=null ? s.rows : CFG.footprint.rows;
  CFG.footprint.minBarWidth = s.min_bar_width!=null ? s.min_bar_width : CFG.footprint.minBarWidth;
  CFG.footprint.buyColor    = s.buy_color  || CFG.footprint.buyColor;
  CFG.footprint.sellColor   = s.sell_color || CFG.footprint.sellColor;
  chart.dirty=true;
});

eel.get_wallpaper_settings()(s=>{
  if(!s) return;
  WALLPAPER.active  = !!s.enabled && !!s.dataUrl;
  WALLPAPER.dataUrl = s.dataUrl || '';
  WALLPAPER.opacity = (s.opacity!=null) ? s.opacity : WALLPAPER.opacity;
  WALLPAPER.blur    = (s.blur!=null) ? s.blur : WALLPAPER.blur;
  WALLPAPER.fit     = s.fit || WALLPAPER.fit;
  WALLPAPER.zoom    = (s.zoom!=null) ? s.zoom : 1.0;
  WALLPAPER.panX    = (s.pan_x!=null) ? s.pan_x : 0;
  WALLPAPER.panY    = (s.pan_y!=null) ? s.pan_y : 0;
  renderWallpaperLayer();
});

eel.change_asset(currentAsset)();
</script>
</body>
</html>''')

# ═══════════════════════════════════════════════
#  MAIN
# ═══════════════════════════════════════════════
if __name__ == '__main__':
    os.makedirs("web", exist_ok=True)
    os.makedirs(WALLPAPER_DIR, exist_ok=True)
    _load_wallpaper_meta()
    write_login_html()
    write_chart_html()
    print("""
╔══════════════════════════════════════════════════════════════╗
║          R I S K Y - X   P R E M I U M  E D I T I O N       ║
║                 Developed by  R I S K Y - X                  ║
╠══════════════════════════════════════════════════════════════╣
║  ✅  Custom Canvas Chart  (HD, 160 FPS render loop)           ║
║  ✅  Liquidity Sweep  (Pine Script v6 port, optimized)        ║
║  ✅  Moving Average  (configurable)                           ║
║  ✅  WebSocket Heartbeat  (45 s, auto-reconnect)              ║
║  ✅  Thread-Safe UI Queue  (flood-protected)                  ║
║  ✅  Animated premium login + social links                    ║
║  ✅  Custom Wallpaper Background  (upload, persisted)         ║
║  ✅  CLEAN CHART  (zone percentages visible, NO dots)         ║
╚══════════════════════════════════════════════════════════════╝
""")
    # eel special-cases sys.frozen and looks inside PyInstaller's internal
    # temp extraction folder instead of next to the exe. We want it to use
    # our real 'web' folder (already anchored to BASE_DIR above), so we
    # temporarily hide the frozen flag just for this call.
    _was_frozen = getattr(sys, 'frozen', False)
    if _was_frozen:
        del sys.frozen
    try:
        eel.init('web')
        # Belt-and-suspenders: also force eel's internal root_path directly,
        # in case a future eel version resolves the frozen path differently.
        eel.root_path = os.path.join(BASE_DIR, 'web')
    finally:
        if _was_frozen:
            sys.frozen = True

    eel.start('login.html', size=(1280, 720), port=0)