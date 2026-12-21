/**
 * Averaged-history UI (the landing Dashboard, page /; also /averaged/).
 *
 * Fetches the aggregated waterfall (binary), the blob-independent stats
 * timeline, and the range's burst counts per model (/api/detections/counts);
 * renders the stats chart, a time-bucketed PSD waterfall with a
 * captures-style selector line, the selected bucket's PSD spectrum,
 * per-bucket stats, and the Bursts chart. Rendering reuses shared-charts.js
 * (powerToColor, drawPSD, burstStacks). Unlike the live and captures pages,
 * no detection boxes are drawn over the waterfall here: averaged data has no
 * per-burst meaning, and the Detections page lists the bursts.
 *
 * Layout is Grafana-inspired: the page uses the full window width and the
 * charts size to their cards (the canvas backing store is matched to the
 * displayed size on boot and on window resize). The charts form a two-column
 * grid that fills the window height: power + waterfall on the left, PSD +
 * Bursts on the right.
 *
 * The waterfall is rotated so its X axis is TIME — identical span and width
 * to the power chart directly above it, so the two are time-correlated — and
 * its Y axis is frequency (low frequencies at the bottom). Clicking selects
 * a time column; the selector is a vertical line on the waterfall, and the
 * same time is marked with a vertical line on the power and Bursts charts
 * so the selection correlates across all panels.
 *
 * "Now" mode (grafana-style, the default): the range end tracks the current
 * time and the range is re-fetched every POLL_MS. The next poll is scheduled
 * only after the previous load finishes, so slow long-range aggregates never
 * stack up. The one-line bar holds the tuning selects and a time-picker
 * button whose dropdown offers quick ranges (sliding windows, Now on) and an
 * absolute From/To form (fixed range, Now off).
 *
 * Stale indicator: whenever the user changes the range/tuning but the new
 * data has not loaded yet, a spinning circle shows next to the range button
 * and the chart panels dim until the load completes.
 *
 * Drag-to-zoom (grafana-style): dragging a horizontal band on the power,
 * Bursts, or waterfall chart zooms the whole page to that absolute range
 * (Now turns off). A sub-threshold drag is a plain click — on the waterfall
 * that selects the time column.
 *
 * Range back/forward: every range change (quick range, absolute Apply,
 * drag-zoom, Now) pushes the previous range on a back stack; the < and >
 * buttons beside the range button walk the stacks (undo/redo), restoring
 * live mode for live ranges and the exact window for absolute ones.
 *
 * Manual display scale: each chart header carries its own Scale low/high
 * inputs (waterfall, PSD: dBFS; power: dB); empty
 * bounds auto-scale from the data. Focusing an empty input fills in the
 * bound currently in use, so the arrow keys step from it; the charts redraw
 * on every edit. The scale is persisted server-side in the DB config table
 * (/api/ui-prefs), so it applies to every browser.
 */
(function () {
    "use strict";

    const MAX_ROWS = 600;
    const MAX_BINS = 512;
    const DAY_MS = 86400000;
    const POLL_MS = 2000;
    // Live polls fetch only the newest rows and merge them (see tailPlan);
    // the whole range is refetched this often to resync anything a tail
    // cannot see (retention pruning, a window inserted far out of order).
    const FULL_RESYNC_MS = 5 * 60000;
    // A tail re-fetches this much before the newest row it holds, so windows
    // the DB writer inserts a little late still land in their rows.
    const TAIL_MARGIN_SEC = 10;
    const PRESET_MS = {
        "5m": 5 * 60000,
        "15m": 15 * 60000,
        "30m": 30 * 60000,
        "1h": 3600000,
        "3h": 3 * 3600000,
        "6h": 6 * 3600000,
        "12h": 12 * 3600000,
        day: DAY_MS,
        "2day": 2 * DAY_MS,
        week: 7 * DAY_MS,
    };
    const PRESET_LABELS = {
        "5m": "Last 5 minutes",
        "15m": "Last 15 minutes",
        "30m": "Last 30 minutes",
        "1h": "Last 1 hour",
        "3h": "Last 3 hours",
        "6h": "Last 6 hours",
        "12h": "Last 12 hours",
        day: "Last 24 hours",
        "2day": "Last 2 days",
        week: "Last 7 days",
    };
    const DEFAULT_PRESET = "15m";
    const PEAKS_LOOKBACK_MS = {
        "3day": 3 * DAY_MS,
        week: 7 * DAY_MS,
        "2week": 14 * DAY_MS,
        month: 30 * DAY_MS,
    };
    const PEAKS_METRIC_LABELS = {
        pwr_max: "peak power",
        pwr_snr: "above noise",
        pwr_avg: "band average",
    };

    const $ = function (id) { return document.getElementById(id); };

    // Fleet mode (window.RFOBS_FLEET, set by the fleet server's page): the
    // page shows one sensor's waterfall and spectrum through the fleet's
    // read-only proxy (apiBase), and every sensor on the power chart (the
    // Bursts chart shows the selected sensor). Display preferences (/api/ui-prefs) stay the fleet's own.
    const FLEET = window.RFOBS_FLEET || null;
    let API = FLEET ? FLEET.apiBase : "";  // changes with the sensor buttons
    // Fleet charts refresh at most this often, over a range snapped to the
    // same step, so the fleet server's cache serves every open page.
    const FLEET_STATS_MS = 10000;

    const state = {
        sinceMs: 0,
        untilMs: 0,
        spanMs: PRESET_MS[DEFAULT_PRESET],
        live: false,
        loading: false,
        loadSeq: 0,      // monotonic token: only the latest load may commit/render
        loadAbort: null, // AbortController for the in-flight load's fetches
        inc: null,       // {key, fullAtMs} of the last full load, for tail polls
        stale: true, // displayed data lags the selected range (spinner on)
        pollTimer: null,
        scaleSaveTimer: null,  // debounced save of edited scale bounds
        cacheKeySaved: null,   // browser-cache key last saved, and when (ms)
        cacheSavedAt: 0,
        pickerOpen: false,
        followLatest: true, // selection tracks the newest row across refreshes
        activePreset: DEFAULT_PRESET,
        rangeBack: [],   // undo stack of range snapshots
        rangeFwd: [],    // redo stack (cleared by each new range change)
        peaks: {
            lookback: "week",
            windowSec: 1800,
            count: 10,
            metric: "pwr_max",
            items: [],     // the peaks from the last successful search
            index: -1,     // which peak is currently open, -1 when none
            open: false,
            seq: 0,        // only the newest search may render, as with loadAll
        },
        wf: null,        // parseWaterfall result: {bucketCount, numBins, meta, rows, stats, freqs}
        stats: null,     // /api/averaged/stats JSON
        burstCounts: null, // /api/detections/counts JSON; {missing: true} on a sensor without it
        countsAtMs: null,  // when burstCounts was fetched (live polls refetch every COUNTS_POLL_MS)
        iqCaptures: [],  // IQ capture spans overlapping the range (availability highlights)
        iqBands: [],     // pixel rects of the drawn highlights, for click/hover hit-testing
        showIq: true,    // the IQ highlights switch on the power chart (remembered per browser)
        selRow: 0,
        crosshairBin: -1,
        hoverMs: null,   // time under the cursor on the power/Bursts charts, or null
        // Fleet mode: every sensor's stats series, which ones the legend hid,
        // and the range/time of the last fetch (see loadFleetStats).
        fleet: { series: [], loaded: false, hidden: loadFleetHidden(), key: null, at: 0,
            prefetchKey: null, prefetchAt: 0 },
        autoScale: {},   // the auto bound each chart last drew with, per scale key
        scale: {
            wf_lo: null, wf_hi: null,
            psd_lo: null, psd_hi: null,
            pwr_lo: null, pwr_hi: null,
        },
    };


    const SCALE_FIELDS = {
        wf_lo: "avg-scale-wf-lo",
        wf_hi: "avg-scale-wf-hi",
        psd_lo: "avg-scale-psd-lo",
        psd_hi: "avg-scale-psd-hi",
        pwr_lo: "avg-scale-pwr-lo",
        pwr_hi: "avg-scale-pwr-hi",
    };
    const SCALE_PAIRS = [
        ["wf_lo", "wf_hi"],
        ["psd_lo", "psd_hi"],
        ["pwr_lo", "pwr_hi"],
    ];

    // --- date helpers ---

    function pad2(n) { return String(n).padStart(2, "0"); }

    function toLocalInput(ms) {
        const d = new Date(ms);
        return d.getFullYear() + "-" + pad2(d.getMonth() + 1) + "-" + pad2(d.getDate())
            + "T" + pad2(d.getHours()) + ":" + pad2(d.getMinutes());
    }

    function fromLocalInput(v) {
        if (!v) return null;
        const d = new Date(v); // datetime-local is parsed as local time
        return isNaN(d.getTime()) ? null : d;
    }

    // Short clock for axis labels; seconds included for sub-10-minute ranges,
    // date prefix for day-and-longer spans.
    function fmtAxisTime(ms) {
        const d = new Date(ms);
        const hm = pad2(d.getHours()) + ":" + pad2(d.getMinutes());
        if (spanSec() >= 86400) return pad2(d.getMonth() + 1) + "/" + pad2(d.getDate()) + " " + hm;
        if (spanSec() < 600) return hm + ":" + pad2(d.getSeconds());
        return hm;
    }

    // --- select helpers ---

    function fillSelect(id, values, fmt, key) {
        const el = $(id);
        el.innerHTML = '<option value="">All</option>';
        for (const v of values) {
            const opt = document.createElement("option");
            opt.value = key(v);
            opt.textContent = fmt(v);
            el.appendChild(opt);
        }
    }

    function setSelectValue(id, value) {
        const el = $(id);
        for (const opt of el.options) {
            if (opt.value === String(value)) { el.value = opt.value; return; }
        }
    }

    // --- binary waterfall parsing ---

    function parseWaterfall(buf) {
        const dv = new DataView(buf);
        const version = dv.getInt32(4, true);
        const rowCount = dv.getInt32(8, true);
        const numBins = dv.getInt32(12, true);
        const meta = {
            bucket_sec: dv.getFloat64(16, true),
            min_db: dv.getFloat64(24, true),
            max_db: dv.getFloat64(32, true),
            total_windows: dv.getFloat64(40, true),
            freq_start_hz: dv.getFloat64(48, true),
            freq_step_hz: dv.getFloat64(56, true),
        };
        let off = 64;
        const rows = [];
        if (version >= 3) {
            // int16, -32768 = no data. v4 is in 0.1 dB steps, v3 in 0.01 dB.
            const div = version >= 4 ? 10 : 100;
            for (let y = 0; y < rowCount; y++) {
                const q = new Int16Array(buf, off, numBins);
                const row = new Array(numBins);
                for (let i = 0; i < numBins; i++) row[i] = q[i] === -32768 ? NaN : q[i] / div;
                rows.push(row);
                off += numBins * 2;
            }
        } else {
            for (let y = 0; y < rowCount; y++) {
                rows.push(Array.from(new Float32Array(buf, off, numBins)));
                off += numBins * 4;
            }
        }
        const stats = [];
        for (let y = 0; y < rowCount; y++) {
            stats.push({
                start_epoch: dv.getFloat64(off, true),
                duration_sec: dv.getFloat64(off + 8, true),
                count: dv.getFloat64(off + 16, true),
                pwr_avg: dv.getFloat64(off + 24, true),
                pwr_max: dv.getFloat64(off + 32, true),
                pwr_median: dv.getFloat64(off + 40, true),
                pwr_std: dv.getFloat64(off + 48, true),
                kurtosis: dv.getFloat64(off + 56, true),
            });
            off += 64;
        }
        const freqs = [];
        for (let i = 0; i < numBins; i++) freqs.push(meta.freq_start_hz + i * meta.freq_step_hz);
        // Raw mode, mirroring the server: it returns one row per window when
        // the range holds max_rows windows or fewer. The row count alone cannot
        // tell (aggregation also yields max_rows or max_rows + 1 buckets), but
        // the per-row window counts sum to the range's window count in both modes.
        let windowCount = 0;
        for (let y = 0; y < rowCount; y++) windowCount += stats[y].count;
        return {
            bucketCount: rowCount, numBins: numBins, meta: meta, rows: rows, stats: stats,
            freqs: freqs, isRaw: windowCount <= MAX_ROWS,
        };
    }

    // --- live ("Now") mode ---

    function schedulePoll() {
        if (!state.live) return;
        if (state.pollTimer) clearTimeout(state.pollTimer);
        state.pollTimer = setTimeout(function () { pollTick(false); }, POLL_MS);
    }

    // A timer tick skips while a load is in flight; the poll after it catches
    // up. A user action (preset, back/forward, refresh, tuning, Now on) must
    // not wait behind that load: it is for the previous range and, still being
    // the latest load, would clear the spinner before the picked range renders.
    // Starting the new load supersedes it: loadAll aborts the old fetches and
    // bumps loadSeq, so the old range can neither render nor clear the spinner.
    function pollTick(userAction) {
        if (!state.live) return;
        if (document.hidden || (state.loading && !userAction)) { schedulePoll(); return; }
        state.untilMs = Date.now();
        state.sinceMs = state.untilMs - state.spanMs;
        // Timer ticks may fetch just the tail; a user action reloads in full.
        loadAll(true, !userAction).then(schedulePoll, schedulePoll);
    }

    // --- incremental live polls ---

    // What a tail can be merged onto: the same tuning and span as the last
    // full load. Anything else needs a full reload.
    function incKey() {
        return [$("avg-center").value, $("avg-samplerate").value, $("avg-gain").value,
            state.spanMs].join("|");
    }

    // Where the next live poll can start instead of refetching the range, or
    // null for a full reload. The tail starts on one of our own rows (a
    // bucket boundary, or a raw window's start) TAIL_MARGIN_SEC before the
    // newest, and aggregated ranges force the same bucket_sec so the server
    // answers on the identical epoch-anchored grid.
    function tailPlan() {
        const wf = state.wf;
        const inc = state.inc;
        if (!state.live || !wf || !wf.bucketCount || !state.stats || !inc) return null;
        if (inc.key !== incKey() || Date.now() - inc.fullAtMs > FULL_RESYNC_MS) return null;
        const last = wf.stats[wf.bucketCount - 1].start_epoch;
        let i = wf.bucketCount - 1;
        while (i > 0 && wf.stats[i].start_epoch > last - TAIL_MARGIN_SEC) i--;
        return { sinceSec: wf.stats[i].start_epoch, bucketSec: wf.isRaw ? null : wf.meta.bucket_sec };
    }

    // Splice a tail onto the held range: keep held rows before the tail's
    // start that are still inside the (slid) range, then append the tail.
    // Returns null when the result is not what a full load would show (axis
    // changed, or a raw range outgrew raw mode), so the caller reloads.
    function mergeTail(tailWf, tailStats, plan) {
        const wf = state.wf;
        if (wf.isRaw !== (plan.bucketSec === null)) return null;
        if (wf.isRaw && !tailWf.isRaw) return null; // the tail itself aggregated
        if (tailWf.bucketCount && (tailWf.numBins !== wf.numBins
            || tailWf.meta.freq_start_hz !== wf.meta.freq_start_hz
            || tailWf.meta.freq_step_hz !== wf.meta.freq_step_hz)) return null;
        const cut = plan.sinceSec - 1e-6;
        const sinceS = state.sinceMs / 1000;
        const bucket = wf.isRaw ? 0 : wf.meta.bucket_sec;
        // Raw rows leave when their start falls before the range (the
        // server's filter); a bucket leaves once it ends before the range.
        const inRange = function (t) { return wf.isRaw ? t >= sinceS : t + bucket > sinceS; };
        const rows = [];
        const stats = [];
        for (let i = 0; i < wf.bucketCount; i++) {
            const t = wf.stats[i].start_epoch;
            if (t >= cut) break;
            if (inRange(t)) { rows.push(wf.rows[i]); stats.push(wf.stats[i]); }
        }
        // A floor-rounded tail grid can open with an empty bucket before the
        // cut; the held row there is the complete one.
        for (let i = 0; i < tailWf.bucketCount; i++) {
            if (tailWf.stats[i].start_epoch < cut) continue;
            rows.push(tailWf.rows[i]);
            stats.push(tailWf.stats[i]);
        }
        if (wf.isRaw && rows.length > MAX_ROWS) return null; // the server would aggregate now
        let windows = 0;
        for (const s of stats) windows += s.count;
        const meta = Object.assign({}, wf.meta, { total_windows: windows });
        if (tailWf.bucketCount) {
            // The colour scale only widens between full loads.
            meta.min_db = Math.min(meta.min_db, tailWf.meta.min_db);
            meta.max_db = Math.max(meta.max_db, tailWf.meta.max_db);
        }
        const points = [];
        const held = state.stats.points || [];
        for (const p of held) {
            const t = Date.parse(p.start_time) / 1000;
            if (t >= cut) break;
            if (inRange(t)) points.push(p);
        }
        for (const p of tailStats.points || []) {
            if (Date.parse(p.start_time) / 1000 >= cut) points.push(p);
        }
        const mergedStats = Object.assign({}, state.stats, { points: points });
        if ((tailStats.points || []).length) {
            mergedStats.min_pwr = Math.min(state.stats.min_pwr, tailStats.min_pwr);
            mergedStats.max_pwr = Math.max(state.stats.max_pwr, tailStats.max_pwr);
        }
        return {
            wf: {
                bucketCount: rows.length, numBins: wf.numBins, meta: meta, rows: rows,
                stats: stats, freqs: wf.freqs, isRaw: wf.isRaw,
            },
            stats: mergedStats,
        };
    }

    // --- range label + picker ---

    function spanLabel() {
        if (state.activePreset) return PRESET_LABELS[state.activePreset];
        const min = Math.max(1, Math.round(state.spanMs / 60000));
        if (min < 60) return "Last " + min + " minutes";
        const h = Math.round(min / 60);
        if (h < 24) return "Last " + h + (h === 1 ? " hour" : " hours");
        const d = Math.round(h / 24);
        return "Last " + d + (d === 1 ? " day" : " days");
    }

    function fmtShort(ms) {
        const d = new Date(ms);
        return pad2(d.getMonth() + 1) + "/" + pad2(d.getDate()) + " "
            + pad2(d.getHours()) + ":" + pad2(d.getMinutes());
    }

    function updateRangeLabel() {
        $("avg-range-label").textContent = state.live
            ? spanLabel()
            : fmtShort(state.sinceMs) + " → " + fmtShort(state.untilMs);
    }

    function openPicker() {
        state.pickerOpen = true;
        // Snapshot of the current window; edits only take effect via Apply.
        $("avg-since").value = toLocalInput(state.sinceMs);
        $("avg-until").value = toLocalInput(state.untilMs);
        $("avg-picker").hidden = false;
    }

    function closePicker() {
        state.pickerOpen = false;
        $("avg-picker").hidden = true;
    }

    // --- peak finder (search the strongest recent events) ---

    // Places the peaks popover under its button, kept inside the bar (the
    // button moves with the bar's wrapping, so this cannot be fixed in CSS).
    function positionPeaksPanel() {
        const panel = $("avg-peaks-panel");
        const body = panel.parentElement.getBoundingClientRect();
        const btn = $("avg-peaks-btn").getBoundingClientRect();
        const maxLeft = Math.max(0, body.width - panel.offsetWidth);
        panel.style.left = Math.min(Math.max(0, btn.left - body.left), maxLeft) + "px";
        panel.style.top = (btn.bottom - body.top + 6) + "px";
    }

    function openPeaks() {
        state.peaks.open = true;
        $("avg-peaks-panel").hidden = false;
        positionPeaksPanel();
        markPeaksButtons();
        loadPeaks();
    }

    function closePeaks() {
        state.peaks.open = false;
        $("avg-peaks-panel").hidden = true;
    }

    // Reflects the current peaks state onto the four control-group buttons.
    // Each group is its own querySelectorAll rather than a generic
    // camelCase-to-attribute conversion: plain and readable beats clever.
    function markPeaksButtons() {
        const p = state.peaks;
        const panel = $("avg-peaks-panel");
        panel.querySelectorAll("[data-peaks-lookback]").forEach(function (node) {
            node.classList.toggle("active", node.dataset.peaksLookback === p.lookback);
        });
        panel.querySelectorAll("[data-peaks-window]").forEach(function (node) {
            node.classList.toggle("active", Number(node.dataset.peaksWindow) === p.windowSec);
        });
        panel.querySelectorAll("[data-peaks-count]").forEach(function (node) {
            node.classList.toggle("active", Number(node.dataset.peaksCount) === p.count);
        });
        panel.querySelectorAll("[data-peaks-metric]").forEach(function (node) {
            node.classList.toggle("active", node.dataset.peaksMetric === p.metric);
        });
    }

    async function loadPeaks() {
        const p = state.peaks;
        const seq = ++p.seq;
        const until = Date.now();
        const since = until - PEAKS_LOOKBACK_MS[p.lookback];
        const params = new URLSearchParams({
            since: new Date(since).toISOString(),
            until: new Date(until).toISOString(),
            window_sec: String(p.windowSec),
            count: String(p.count),
            metric: p.metric,
        });
        const center = $("avg-center").value;
        const rate = $("avg-samplerate").value;
        const gain = $("avg-gain").value;
        if (center) params.set("sdr_center", center);
        if (rate) params.set("sample_rate", rate);
        if (gain) params.set("gain", gain);

        $("avg-peaks-list").innerHTML = '<div class="avg-peaks-empty">Searching...</div>';
        $("avg-peaks-foot").textContent = "";
        const started = Date.now();
        try {
            const res = await fetch(API + "/api/averaged/peaks?" + params.toString());
            if (!res.ok) throw new Error("HTTP " + res.status);
            const body = await res.json();
            if (seq !== p.seq) return;   // a newer search has taken over
            // A new search replaces items wholesale; re-locate the peak that
            // was open (if any) by its peak_time so the label/arrows keep
            // pointing at the same event instead of a stale index into the
            // new list. Not found (it fell out of this search) means the
            // range no longer corresponds to a peak, so drop back to -1.
            const openPeakTime = p.index >= 0 && p.items[p.index]
                ? p.items[p.index].peak_time
                : null;
            p.items = body.peaks;
            p.index = openPeakTime === null
                ? -1
                : p.items.findIndex(function (x) { return x.peak_time === openPeakTime; });
            renderPeaks(body, Date.now() - started);
            updatePeakNav();
        } catch (err) {
            if (seq !== p.seq) return;
            $("avg-peaks-list").innerHTML = "";
            $("avg-peaks-foot").textContent = "Peak search failed: " + err.message;
        }
    }

    function renderPeaks(body, elapsedMs) {
        const list = $("avg-peaks-list");
        list.innerHTML = "";
        if (!body.peaks.length) {
            list.innerHTML =
                '<div class="avg-peaks-empty">No data in the last ' +
                peaksLookbackLabel() + "</div>";
            return;
        }
        const top = Math.max.apply(null, body.peaks.map(function (x) { return x.value; }));
        const bottom = Math.min.apply(null, body.peaks.map(function (x) { return x.value; }));
        const span = top - bottom || 1;
        for (const peak of body.peaks) {
            const row = document.createElement("button");
            row.type = "button";
            row.className = "avg-peaks-item";
            row.dataset.peakRank = String(peak.rank);
            const bars = Math.max(1, Math.round(((peak.value - bottom) / span) * 7) + 1);
            row.innerHTML =
                '<span class="avg-peaks-rank">' + peak.rank + "</span>" +
                '<span class="avg-peaks-when">' + fmtShort(Date.parse(peak.peak_time)) + "</span>" +
                '<span class="avg-peaks-value">' + peak.value.toFixed(1) + " dB</span>" +
                '<span class="avg-peaks-bar">' + "#".repeat(bars) + "</span>" +
                (peak.psd_available ? "" : '<span class="avg-peaks-tag">stats only</span>');
            list.appendChild(row);
        }
        const foot = [
            "ranked by " + PEAKS_METRIC_LABELS[body.metric] +
            ", searched " + peaksLookbackLabel() + " in " + (elapsedMs / 1000).toFixed(2) + " s",
        ];
        const covered = Date.parse(body.covered_since);
        if (covered > Date.now() - PEAKS_LOOKBACK_MS[state.peaks.lookback] + 60000) {
            foot.push("history only reaches back to " + fmtShort(covered));
        }
        if (body.truncated) foot.push("one long event dominates this range");
        $("avg-peaks-foot").textContent = foot.join(" - ");
    }

    function peaksLookbackLabel() {
        return { "3day": "3 days", week: "7 days", "2week": "2 weeks", month: "1 month" }[
            state.peaks.lookback];
    }

    function applyPeak(idx) {
        const p = state.peaks;
        const peak = p.items[idx];
        if (!peak) return;
        // Same path as the absolute-range Apply button, so back/forward works.
        pushRangeHistory();
        state.sinceMs = Date.parse(peak.since);
        state.untilMs = Date.parse(peak.until);
        state.spanMs = state.untilMs - state.sinceMs;
        state.activePreset = null;
        p.index = idx;
        markPresetButtons();
        updatePeakNav();
        setLive(false);
        setStale(true);
        loadAll(false);
    }

    function pickPeak(rank) {
        const idx = state.peaks.items.findIndex(function (x) { return x.rank === rank; });
        if (idx < 0) return;
        applyPeak(idx);
        closePeaks();
    }

    function stepPeak(delta) {
        const next = state.peaks.index + delta;
        if (next < 0 || next >= state.peaks.items.length) return;
        applyPeak(next);   // from the cached list; no refetch
    }

    function updatePeakNav() {
        const p = state.peaks;
        const active = p.index >= 0 && p.index < p.items.length;
        $("avg-peaks-label").textContent = active
            ? "Peak " + (p.index + 1) + "/" + p.items.length
            : "Peaks";
        $("avg-peaks-prev").hidden = !active;
        $("avg-peaks-next").hidden = !active;
        $("avg-peaks-prev").disabled = !active || p.index === 0;
        $("avg-peaks-next").disabled = !active || p.index === p.items.length - 1;
        // The nav arrows and label width move the button.
        if (p.open) positionPeaksPanel();
    }

    // The range no longer corresponds to a peak, so stop claiming it does.
    function clearPeakMode() {
        if (state.peaks.index < 0) return;
        state.peaks.index = -1;
        updatePeakNav();
    }

    // --- range back/forward history (undo/redo of range selections) ---

    function rangeSnapshot() {
        return {
            sinceMs: state.sinceMs,
            untilMs: state.untilMs,
            spanMs: state.spanMs,
            live: state.live,
            activePreset: state.activePreset,
        };
    }

    // Every user range change pushes the previous range; a new change clears
    // the redo stack (standard undo/redo semantics).
    function pushRangeHistory() {
        state.rangeBack.push(rangeSnapshot());
        if (state.rangeBack.length > 50) state.rangeBack.shift();
        state.rangeFwd = [];
        updateNavButtons();
    }

    function applyRangeSnapshot(s) {
        clearPeakMode();
        state.activePreset = s.activePreset;
        state.spanMs = s.spanMs;
        markPresetButtons();
        updateRangeLabel();
        setStale(true);
        if (s.live) {
            if (state.live) pollTick(true); // re-anchor the sliding window
            else setLive(true);         // setLive polls right away
        } else {
            state.sinceMs = s.sinceMs;
            state.untilMs = s.untilMs;
            setLive(false);
            loadAll(false);
        }
    }

    function navRange(fromStack, toStack) {
        const s = fromStack.pop();
        if (!s) return;
        toStack.push(rangeSnapshot());
        applyRangeSnapshot(s);
        updateNavButtons();
    }

    function updateNavButtons() {
        $("avg-back").disabled = !state.rangeBack.length;
        $("avg-fwd").disabled = !state.rangeFwd.length;
    }

    // --- display scale (per-chart low/high inputs, persisted in the DB) ---

    // Reflect state.scale in the header inputs (boot, and reverting after a
    // rejected edit).
    function syncScaleInputs() {
        for (const key in SCALE_FIELDS) {
            const v = state.scale[key];
            $(SCALE_FIELDS[key]).value = v != null ? String(v) : "";
        }
    }

    function markScaleInvalid(keys, msg) {
        for (const key in SCALE_FIELDS) {
            const el = $(SCALE_FIELDS[key]);
            const bad = keys.indexOf(key) >= 0;
            el.classList.toggle("avg-scale-invalid", bad);
            el.title = bad ? msg : "";
        }
    }

    async function saveScale(scale) {
        try {
            const r = await fetch("/api/ui-prefs", {
                method: "PUT",
                headers: { "Content-Type": "application/json" },
                body: JSON.stringify({ scale: scale }),
            });
            if (!r.ok) {
                const body = await r.json().catch(function () { return {}; });
                markScaleInvalid(Object.keys(SCALE_FIELDS), body.detail || ("Save failed (" + r.status + ")"));
                return;
            }
            state.scale = scale;
            markScaleInvalid([], "");
            if (state.wf) renderAll();
        } catch (_) {
            markScaleInvalid(Object.keys(SCALE_FIELDS), "Save failed (network error).");
        }
    }

    // Read and validate the whole set of scale inputs. Empty means auto for
    // that bound. Returns {scale} or {bad: keys, msg}.
    function readScaleInputs() {
        const scale = {};
        for (const key in SCALE_FIELDS) {
            const raw = $(SCALE_FIELDS[key]).value.trim();
            if (raw === "") { scale[key] = null; continue; }
            const v = Number(raw);
            if (!isFinite(v)) return { bad: [key], msg: "Bounds must be numbers (or empty for auto)." };
            scale[key] = v;
        }
        for (const pair of SCALE_PAIRS) {
            const lo = scale[pair[0]], hi = scale[pair[1]];
            if (lo != null && hi != null && lo >= hi) return { bad: pair, msg: "Low must be less than high." };
        }
        return { scale: scale };
    }

    // A scale input changed (Enter/blur): validate and save now.
    function applyScaleInputs() {
        clearTimeout(state.scaleSaveTimer);
        const r = readScaleInputs();
        if (r.bad) { markScaleInvalid(r.bad, r.msg); return; }
        saveScale(r.scale);
    }

    // Each edit (typing, arrow keys, spinner): redraw with the new bounds at
    // once and save shortly after the edits stop. A half-typed value ("-")
    // just waits; it is flagged only when the edit is committed.
    const SCALE_SAVE_DELAY_MS = 600;

    function previewScaleInputs() {
        const r = readScaleInputs();
        if (r.bad) return;
        state.scale = r.scale;
        markScaleInvalid([], "");
        if (state.wf) renderAll();
        clearTimeout(state.scaleSaveTimer);
        state.scaleSaveTimer = setTimeout(function () { saveScale(r.scale); }, SCALE_SAVE_DELAY_MS);
    }

    // Fill an empty bound with the value the chart is drawing with, rounded
    // outward to whole dB, so the arrow keys step from it.
    // Left untouched, it reverts to empty (auto) on blur.
    function fillScaleFromAuto(el, key) {
        if (el.value.trim() !== "") return;
        const a = state.autoScale[key];
        if (a == null || !isFinite(a)) return;
        const step = 1;
        const lo = key.slice(-3) === "_lo";
        const v = (lo ? Math.floor(a / step) : Math.ceil(a / step)) * step;
        el.value = String(Number(v.toFixed(step < 1 ? 1 : 0)));
        el.dataset.autofilled = "1";
    }

    // Effective waterfall color range: manual bounds override the
    // data-driven meta range, per side.
    function wfRange() {
        const m = state.wf.meta;
        state.autoScale.wf_lo = m.min_db;
        state.autoScale.wf_hi = m.max_db;
        return {
            min: state.scale.wf_lo != null ? state.scale.wf_lo : m.min_db,
            max: state.scale.wf_hi != null ? state.scale.wf_hi : m.max_db,
        };
    }

    // Effective PSD Y range: same data-driven auto baseline as the waterfall,
    // with its own independent manual bounds.
    function psdRange() {
        const m = state.wf.meta;
        state.autoScale.psd_lo = m.min_db;
        state.autoScale.psd_hi = m.max_db;
        return {
            min: state.scale.psd_lo != null ? state.scale.psd_lo : m.min_db,
            max: state.scale.psd_hi != null ? state.scale.psd_hi : m.max_db,
        };
    }

    // Manual bound override for the line charts: an unset side keeps the
    // auto (data + padding) bound.
    function chartRange(lo, hi, pad, loKey, hiKey) {
        state.autoScale[loKey] = lo - pad;
        state.autoScale[hiKey] = hi + pad;
        let outLo = state.scale[loKey] != null ? state.scale[loKey] : lo - pad;
        let outHi = state.scale[hiKey] != null ? state.scale[hiKey] : hi + pad;
        if (outHi <= outLo) outHi = outLo + 1; // never invert, even vs. data
        return { lo: outLo, hi: outHi };
    }

    // fromCache: the range was just restored from the browser cache, so the
    // first poll may fetch only the tail (or reload in the background).
    function setLive(on, fromCache) {
        state.live = on;
        $("avg-now").classList.toggle("on", on);
        updateRangeLabel();
        if (state.pollTimer) { clearTimeout(state.pollTimer); state.pollTimer = null; }
        if (on) {
            pollTick(!fromCache);
        } else {
            $("avg-updated").textContent = "";
            const st = $("avg-status");
            st.textContent = st.textContent.replace(/ - retrying$/, "");
        }
    }

    function markPresetButtons() {
        document.querySelectorAll("[data-preset]").forEach(function (b) {
            b.classList.toggle("active", b.dataset.preset === state.activePreset);
        });
    }

    // --- stale indicator (spinner + dimmed panels) ---

    function setStale(on) {
        state.stale = on;
        $("avg-spinner").classList.toggle("on", on);
        document.querySelectorAll(".avg-panel").forEach(function (el) {
            el.classList.toggle("stale", on);
        });
    }

    // Reload after a user action that changed the range or tuning.
    function reload() {
        setStale(true);
        if (state.live) pollTick(true); // pollTick reloads immediately
        else loadAll(false);
    }

    // --- canvas sizing ---

    // Wide layout: the waterfall card also holds the colour bar and the time
    // slider, so with two equal grid rows its plot is shorter than the power
    // plot above it. Give the bottom row exactly that extra height (the CSS
    // reads --avg-wf-extra) so the two time-aligned plots are the same height.
    function matchWaterfallHeight() {
        const grid = document.querySelector(".avg-grid");
        if (!grid) return;
        if (!window.matchMedia("(min-width: 901px)").matches) {
            grid.style.removeProperty("--avg-wf-extra");
            return;
        }
        const chrome = function (id) {
            const c = $(id);
            const card = c.closest(".card");
            return card.getBoundingClientRect().height - c.getBoundingClientRect().height;
        };
        const extra = Math.max(0, Math.round(chrome("avg-wf") - chrome("avg-stats-canvas")));
        const want = extra + "px";
        if (grid.style.getPropertyValue("--avg-wf-extra") !== want) {
            grid.style.setProperty("--avg-wf-extra", want);
        }
    }

    // Match each chart canvas's backing store to its displayed size so the
    // charts are crisp at any window width. CSS controls the display size.
    function fitCanvases() {
        matchWaterfallHeight();
        ["avg-stats-canvas", "avg-wf", "avg-wf-overlay", "avg-psd", "avg-bursts"].forEach(function (id) {
            const c = $(id);
            const w = Math.max(64, Math.round(c.clientWidth));
            const h = Math.max(64, Math.round(c.clientHeight));
            if (c.width !== w) c.width = w;
            if (c.height !== h) c.height = h;
        });
    }

    // --- loading ---

    function tuningParams() {
        return rangeParams(currentTuning(), state.sinceMs, state.untilMs);
    }

    function currentTuning() {
        return {
            center: $("avg-center").value,
            rate: $("avg-samplerate").value,
            gain: $("avg-gain").value,
        };
    }

    function rangeParams(t, sinceMs, untilMs) {
        const p = new URLSearchParams({
            since: new Date(sinceMs).toISOString(),
            until: new Date(untilMs).toISOString(),
        });
        if (t.center) p.set("sdr_center", t.center);
        if (t.rate) p.set("sample_rate", t.rate);
        if (t.gain) p.set("gain", t.gain);
        p.set("max_rows", String(MAX_ROWS));
        p.set("max_bins", String(MAX_BINS));
        return p;
    }

    // Fetch that labels its rejection with the endpoint name, so a failed load
    // can say WHICH request died rather than just "Load failed".
    function tagged(name, url, signal) {
        return fetch(url, { signal: signal }).catch(function (err) {
            err.endpoint = name;
            throw err;
        });
    }

    function fmtUptime(sec) {
        if (sec < 120) return Math.round(sec) + "s";
        if (sec < 7200) return Math.round(sec / 60) + " min";
        return (sec / 3600).toFixed(1) + " h";
    }

    // Build the detail for a failed load: which request died, why, after how
    // long, and whether the server is back and freshly restarted. A pipeline
    // watchdog escalation or an OOM kill ends the process under the request, so
    // the fetch rejects with no status; uptime_sec tells that apart from a
    // network drop. One cheap /api/health probe, never a retry of the load.
    async function describeLoadFailure(err, startedAt) {
        const secs = ((performance.now() - startedAt) / 1000).toFixed(0);
        const what = (err && err.endpoint) || "request";
        const why = err && err.name === "AbortError"
            ? "aborted"
            : (err && (err.message || err.name)) || "network error";
        let server = "server unreachable";
        try {
            const resp = await fetch(API + "/api/health", { cache: "no-store" });
            const health = resp.ok ? await resp.json() : null;
            const up = health && health.uptime_sec;
            if (up == null) {
                server = "server up";
            } else if (up <= Number(secs) + 5) {
                // Younger than the load that just died: the process went away
                // under the request (watchdog escalation, OOM kill, a deploy).
                server = "server restarted during the load (up " + Math.round(up) + "s)";
            } else {
                server = "server up " + fmtUptime(up);
            }
        } catch (_) {
            // Leave "server unreachable": the probe itself failed.
        }
        return what + " (" + why + ") after " + secs + "s - " + server;
    }

    async function loadAll(background, allowTail) {
        // Request-sequencing guard: a range change (drag-zoom, preset, Apply) can
        // fire a new load while a previous one — most often a "Now" poll for the
        // wider range — is still in flight. That older request often resolves
        // LAST (its wider aggregate is a larger, slower response), so without a
        // guard it overwrites state.wf and re-renders the coarse pre-zoom data
        // under the newly zoomed axis (looks like "zoom didn't recompute"). Each
        // load takes a token; a response may only commit while it is still the
        // latest. We also abort the previous load's fetches so they don't linger.
        const seq = ++state.loadSeq;
        if (state.loadAbort) state.loadAbort.abort();
        const abort = new AbortController();
        state.loadAbort = abort;
        state.loading = true;
        let ok = false;
        try {
            if (!background) $("avg-status").textContent = "Computing aggregate...";
            state.crosshairBin = -1;

            // Remember what to re-select after the refresh: the newest row
            // (follow mode) or the same window time the user picked.
            const prevFollow = state.followLatest;
            const prevEpoch = (state.wf && state.selRow >= 0 && state.selRow < state.wf.bucketCount)
                ? state.wf.stats[state.selRow].start_epoch : null;

            const params = tuningParams();
            // A live poll on an unchanged range fetches only the newest rows.
            const plan = allowTail ? tailPlan() : null;
            const rangeParams = new URLSearchParams(params);
            if (plan) {
                rangeParams.set("since", new Date(plan.sinceSec * 1000).toISOString());
                if (plan.bucketSec !== null) rangeParams.set("bucket_sec", String(plan.bucketSec));
            }
            const startedAt = performance.now();
            // Counts cover the whole range: a live tail poll refetches them
            // only every COUNTS_POLL_MS and otherwise keeps the ones it has.
            const fetchCounts = countsDue(!!plan, state.countsAtMs, Date.now());
            let wfResp, statsResp, countsResp, iqResp;
            try {
                [wfResp, statsResp, countsResp, iqResp] = await Promise.all([
                    tagged("waterfall", API + "/api/averaged/waterfall?" + rangeParams.toString(), abort.signal),
                    tagged("stats", API + "/api/averaged/stats?" + rangeParams.toString(), abort.signal),
                    fetchCounts
                        ? tagged("counts", API + "/api/detections/counts?" + params.toString(), abort.signal)
                        : Promise.resolve(null),
                    tagged("iq-captures", API + "/api/iq-captures?" + params.toString(), abort.signal),
                ]);
            } catch (err) {
                // Superseded (our own abort) or a genuine network error: only the
                // current load may report; a stale one stays silent.
                if (seq !== state.loadSeq) return;
                const detail = await describeLoadFailure(err, startedAt);
                if (seq !== state.loadSeq) return; // the health probe awaited
                $("avg-status").textContent = state.live
                    ? "Update failed: " + detail + " - retrying"
                    : "Load failed: " + detail;
                return;
            }
            if (seq !== state.loadSeq) return; // a newer load started: discard this response
            if (!wfResp.ok) {
                $("avg-status").textContent = "Waterfall load failed (" + wfResp.status + ")"
                    + (state.live ? " - retrying" : "");
                return;
            }
            // Read every body before committing anything, re-checking the token
            // after each await so a stale response can never render or mutate state.
            const buf = await wfResp.arrayBuffer();
            if (seq !== state.loadSeq) return;
            let wf = parseWaterfall(buf);
            let statsJson = statsResp.ok ? await statsResp.json() : null;
            if (seq !== state.loadSeq) return;
            const counts = fetchCounts ? await readCounts(countsResp) : null;
            if (seq !== state.loadSeq) return;
            const iqList = iqResp && iqResp.ok ? (await iqResp.json()).captures : [];
            if (seq !== state.loadSeq) return;
            if (plan) {
                const merged = statsJson ? mergeTail(wf, statsJson, plan) : null;
                if (!merged) {
                    // The tail cannot stand in for the range: reload it whole.
                    // Clearing inc makes the next tailPlan() return null.
                    state.inc = null;
                    state.loading = false;
                    return await loadAll(background, false);
                }
                wf = merged.wf;
                statsJson = merged.stats;
            } else {
                state.inc = { key: incKey(), fullAtMs: Date.now() };
            }
            state.wf = wf;
            state.stats = statsJson;
            // A failed refetch on a live poll keeps the counts already shown.
            if (fetchCounts && (counts || !plan)) {
                state.burstCounts = counts;
                state.countsAtMs = Date.now();
            }
            state.iqCaptures = iqList || [];
            const slider = $("avg-slider");
            slider.min = "0";
            slider.max = String(Math.max(0, state.wf.bucketCount - 1));
            if (!state.wf.bucketCount) {
                // Each chart already says the range is empty.
                $("avg-status").textContent = "";
                $("avg-updated").textContent = "Updated " + new Date().toLocaleTimeString();
                renderWaterfall();
                renderStatsChart();
                renderBurstsChart();
                renderPSD();
                renderBucketStats();
                updateWfLabel();
                ok = true;
                return;
            }
            if (prevFollow) {
                // Track the newest bucket that actually has windows; the grid's
                // last bucket can still be empty (its span is only just starting).
                let last = state.wf.bucketCount - 1;
                while (last > 0 && state.wf.stats[last].count === 0) last--;
                state.selRow = last;
            } else if (prevEpoch != null) {
                let idx = -1;
                for (let i = 0; i < state.wf.bucketCount; i++) {
                    if (state.wf.stats[i].start_epoch === prevEpoch) { idx = i; break; }
                }
                // The grid can change under the selection (raw rows become
                // buckets, or the bucket size changes): keep the selected
                // time, not the row number, which would point elsewhere.
                state.selRow = idx >= 0 ? idx : rowAtTime(state.wf.stats, prevEpoch);
            } else {
                state.selRow = Math.min(state.selRow, state.wf.bucketCount - 1);
            }
            slider.value = String(state.selRow);
            $("avg-time").textContent =
                new Date(state.wf.stats[state.selRow].start_epoch * 1000).toLocaleString();
            // The status line only carries loading and error messages; the
            // window/bucket counts are in the waterfall label.
            $("avg-status").textContent = "";
            $("avg-updated").textContent = "Updated " + new Date().toLocaleTimeString();
            renderAll();
            ok = true;
            saveToCache(!plan);
            loadFleetStats(!background);
            prefetchOthers(!background);
        } finally {
            // Only the latest load owns the shared flags; a superseded load must
            // not clear loading/stale out from under the newer one still running.
            if (seq === state.loadSeq) {
                state.loading = false;
                // Successful loads always clear the stale flag. Failed loads clear
                // it too when Now is off (the error is in the status line); in Now
                // mode the flag stays on while the poll loop retries.
                if (ok || !state.live) setStale(false);
            }
        }
    }

    // --- fleet: every sensor's power ---

    // A function declaration (hoisted), with its key inline: `state` calls it
    // before any const below this point exists.
    function loadFleetHidden() {
        try {
            return new Set(JSON.parse(localStorage.getItem("rfobs.fleet.hidden") || "[]"));
        } catch (_) {
            return new Set();
        }
    }

    // Fetch every sensor's stats for the shown range. Live: at most every
    // FLEET_STATS_MS, over a range whose end is snapped to that step; a
    // changed range (or force) fetches at once.
    async function loadFleetStats(force) {
        if (!FLEET) return;
        const now = Date.now();
        const key = state.live ? "live|" + state.spanMs : state.sinceMs + "|" + state.untilMs;
        if (!force && state.fleet.key === key && now - state.fleet.at < FLEET_STATS_MS) return;
        state.fleet.key = key;
        state.fleet.at = now;
        let since = state.sinceMs, until = state.untilMs;
        if (state.live) {
            until = Math.ceil(now / FLEET_STATS_MS) * FLEET_STATS_MS;
            since = until - state.spanMs;
        }
        const p = new URLSearchParams({
            since: new Date(since).toISOString(),
            until: new Date(until).toISOString(),
            max_points: "600",
        });
        try {
            const r = await fetch("/fleet/api/stats?" + p.toString());
            if (!r.ok || state.fleet.key !== key) return;
            const body = await r.json();
            if (state.fleet.key !== key) return;  // a newer range was asked for
            state.fleet.series = body.sensors || [];
            state.fleet.loaded = true;
            renderFleetLegends();
            renderStatsChart();
            renderBurstsChart();
        } catch (_) { /* the next load retries */ }
    }

    // The clickable sensor legend under each time chart: a click hides or
    // shows that sensor on both charts (remembered per browser).
    function renderFleetLegends() {
        if (!FLEET) return;
        const html = state.fleet.series.map(function (s) {
            const off = state.fleet.hidden.has(s.id);
            const title = s.error ? "No data: " + s.error : (off ? "Show " : "Hide ") + s.label;
            return '<button type="button" class="fleet-legend-item' + (off ? " off" : "")
                + (s.error ? " error" : "") + '" data-id="' + escapeHtml(s.id) + '" title="'
                + escapeHtml(title) + '"><span class="fleet-swatch" style="background:'
                + escapeHtml(s.colour) + ';"></span>' + escapeHtml(s.label)
                + (s.error ? " (offline)" : "") + "</button>";
        }).join("");
        for (const id of ["fleet-legend-pwr"]) {
            const el = $(id);
            if (el) el.innerHTML = html;
        }
    }

    function escapeHtml(v) {
        return String(v == null ? "" : v).replace(/[&<>"']/g, function (c) {
            return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c];
        });
    }

    function setupFleetLegends() {
        if (!FLEET) return;
        for (const id of ["fleet-legend-pwr"]) {
            const el = $(id);
            if (!el) continue;
            el.addEventListener("click", function (e) {
                const btn = e.target.closest(".fleet-legend-item");
                if (!btn) return;
                const sid = btn.dataset.id;
                if (state.fleet.hidden.has(sid)) state.fleet.hidden.delete(sid);
                else state.fleet.hidden.add(sid);
                try {
                    localStorage.setItem("rfobs.fleet.hidden", JSON.stringify(Array.from(state.fleet.hidden)));
                } catch (_) { /* not remembered */ }
                renderFleetLegends();
                renderStatsChart();
                renderBurstsChart();
            });
        }
    }

    // --- browser cache ---
    //
    // The last load of each live preset and tuning is kept in IndexedDB, so
    // reopening the Dashboard paints at once from it and then fetches only the
    // rows since (the live tail), or reloads in the background when it is
    // older than FULL_RESYNC_MS. Per browser; best effort: any storage error
    // just means a normal load.
    const CACHE_DB = "rfobs-dashboard";
    const CACHE_STORE = "ranges";
    const CACHE_MAX_AGE_MS = 60 * 60000;  // older is not worth painting
    const CACHE_KEEP = 6;                 // presets/tunings kept
    const CACHE_SAVE_MS = 30000;          // live polls re-save at most this often

    let cacheDbPromise = null;
    function cacheDb() {
        if (!cacheDbPromise) {
            cacheDbPromise = new Promise(function (resolve) {
                try {
                    const req = indexedDB.open(CACHE_DB, 1);
                    req.onupgradeneeded = function () {
                        req.result.createObjectStore(CACHE_STORE, { keyPath: "key" });
                    };
                    req.onsuccess = function () { resolve(req.result); };
                    req.onerror = function () { resolve(null); };
                    req.onblocked = function () { resolve(null); };
                } catch (_) {
                    resolve(null);
                }
            });
        }
        return cacheDbPromise;
    }

    // Live presets only: an absolute range has nothing to fetch a tail of.
    function cacheKey() {
        if (!state.activePreset) return null;
        // In the fleet the same page shows any sensor: key by sensor too.
        return [FLEET ? FLEET.selected : "", state.activePreset, $("avg-center").value,
            $("avg-samplerate").value, $("avg-gain").value].join("|");
    }

    function idbRequest(req) {
        return new Promise(function (resolve) {
            req.onsuccess = function () { resolve(req.result); };
            req.onerror = function () { resolve(undefined); };
        });
    }

    async function saveToCache(force) {
        const key = state.live ? cacheKey() : null;
        if (!key || !state.wf || !state.stats || !state.inc) return;
        const now = Date.now();
        if (!force && state.cacheKeySaved === key && now - state.cacheSavedAt < CACHE_SAVE_MS) return;
        state.cacheKeySaved = key;
        state.cacheSavedAt = now;
        try {
            const db = await cacheDb();
            if (!db) return;
            const wf = state.wf;
            // Rows as one Float32Array: structured clone copies it as bytes.
            const flat = new Float32Array(wf.bucketCount * wf.numBins);
            for (let y = 0; y < wf.bucketCount; y++) flat.set(wf.rows[y], y * wf.numBins);
            const entry = {
                key: key,
                savedAt: now,
                fullAtMs: state.inc.fullAtMs,
                spanMs: state.spanMs,
                wf: { bucketCount: wf.bucketCount, numBins: wf.numBins, meta: wf.meta,
                    stats: wf.stats, freqs: wf.freqs, isRaw: wf.isRaw, rows: flat },
                stats: state.stats,
                burstCounts: state.burstCounts,
                iqCaptures: state.iqCaptures,
            };
            const tx = db.transaction(CACHE_STORE, "readwrite");
            const store = tx.objectStore(CACHE_STORE);
            store.put(entry);
            const all = await idbRequest(store.getAll());
            if (Array.isArray(all) && all.length > CACHE_KEEP) {
                all.sort(function (a, b) { return b.savedAt - a.savedAt; });
                for (const old of all.slice(CACHE_KEEP)) store.delete(old.key);
            }
        } catch (_) { /* not cached; the next load is a normal one */ }
    }

    // Paint the cached copy of the current preset and tuning, if any. Returns
    // true when it did (the caller then lets the first poll fetch the tail).
    async function restoreFromCache() {
        const key = cacheKey();
        if (!key) return false;
        try {
            const db = await cacheDb();
            if (!db) return false;
            const tx = db.transaction(CACHE_STORE, "readonly");
            const e = await idbRequest(tx.objectStore(CACHE_STORE).get(key));
            if (!e || Date.now() - e.savedAt > CACHE_MAX_AGE_MS || e.spanMs !== state.spanMs) return false;
            if (state.wf) return false;  // a load already landed
            const rows = [];
            for (let y = 0; y < e.wf.bucketCount; y++) {
                rows.push(Array.from(e.wf.rows.subarray(y * e.wf.numBins, (y + 1) * e.wf.numBins)));
            }
            state.wf = Object.assign({}, e.wf, { rows: rows });
            state.stats = e.stats;
            state.burstCounts = e.burstCounts || null;
            state.countsAtMs = null;
            state.iqCaptures = e.iqCaptures || [];
            state.inc = { key: incKey(), fullAtMs: e.fullAtMs };
            state.untilMs = Date.now();
            state.sinceMs = state.untilMs - state.spanMs;
            const slider = $("avg-slider");
            slider.min = "0";
            slider.max = String(Math.max(0, state.wf.bucketCount - 1));
            let last = Math.max(0, state.wf.bucketCount - 1);
            while (last > 0 && state.wf.stats[last].count === 0) last--;
            state.selRow = last;
            slider.value = String(last);
            if (state.wf.bucketCount) {
                $("avg-time").textContent =
                    new Date(state.wf.stats[last].start_epoch * 1000).toLocaleString();
            }
            $("avg-updated").textContent = "Cached " + new Date(e.savedAt).toLocaleTimeString();
            renderAll();
            setStale(true);  // the spinner runs until the fresh data lands
            return true;
        } catch (_) {
            return false;
        }
    }

    // --- rendering ---

    function renderAll() {
        renderLegend();
        renderWaterfall();
        renderStatsChart();
        renderBurstsChart();
        renderPSD();
        renderBucketStats();
        updateWfLabel();
    }

    function renderLegend() {
        const ctx = $("avg-legend").getContext("2d");
        for (let x = 0; x < 200; x++) {
            const c = powerToColor(x, 0, 199);
            ctx.fillStyle = "rgb(" + c[0] + "," + c[1] + "," + c[2] + ")";
            ctx.fillRect(x, 0, 1, 12);
        }
        const r = wfRange();
        $("avg-legend-min").textContent = r.min.toFixed(0);
        $("avg-legend-max").textContent = r.max.toFixed(0);
        $("avg-legend-unit").textContent = "dBFS";
    }

    function spanSec() { return (state.untilMs - state.sinceMs) / 1000; }
    function sinceSec() { return state.sinceMs / 1000; }
    function xForSec(sec, W) { return ((sec - sinceSec()) / spanSec()) * W; }

    // End (epoch s) of row i's painted span. Normally start + duration_sec. In
    // raw mode, rows stored before 2026-09-28 carry the nominal DURATION_SEC
    // while the windows were really spaced wider, which left a dark stripe
    // after every row; extend such a row to the next row's start when the gap
    // is under 2x its own duration. Longer gaps (outages, restarts) stay dark.
    function rowEndSec(idx) {
        const wf = state.wf;
        const s = wf.stats[idx];
        const end = s.start_epoch + s.duration_sec;
        if (wf.isRaw && idx + 1 < wf.bucketCount) {
            const next = wf.stats[idx + 1].start_epoch;
            if (next > end && next - end < 2 * s.duration_sec) return next;
        }
        return end;
    }

    // Pixel columns covered by row i: [x0, x1) from its start to rowEndSec. In
    // raw mode (few windows) each window stretches to its real time span; in
    // aggregated mode buckets tile the full width.
    function colSpan(idx, W) {
        const s = state.wf.stats[idx];
        const x0 = Math.max(0, Math.min(W - 1, Math.floor(xForSec(s.start_epoch, W))));
        const x1 = Math.max(0, Math.min(W, Math.ceil(xForSec(rowEndSec(idx), W))));
        return { x0: x0, x1: Math.max(x0 + 1, x1) };
    }

    // Waterfall: X = time (aligned with the stats chart above), Y = frequency
    // (low frequencies at the bottom, matching the PSD plot orientation).
    function renderWaterfall() {
        const canvas = $("avg-wf");
        const W = canvas.width;
        const H = canvas.height;
        const ctx = canvas.getContext("2d");
        const range = wfRange();
        const min = range.min, max = range.max;
        const N = state.wf.numBins;
        const img = ctx.createImageData(W, H);
        // Dark base (no data / gaps).
        for (let i = 0; i < img.data.length; i += 4) {
            img.data[i] = 18; img.data[i + 1] = 18; img.data[i + 2] = 30; img.data[i + 3] = 255;
        }
        for (let i = 0; i < state.wf.bucketCount; i++) {
            if (state.wf.stats[i].count === 0) continue; // empty bucket: leave the dark gap
            const span = colSpan(i, W);
            const powers = state.wf.rows[i];
            // Pre-render this bucket's frequency column once, then stamp it
            // into every pixel column of the bucket's time span.
            const col = new Uint8Array(H * 4);
            for (let y = 0; y < H; y++) {
                const bin = Math.min(N - 1, Math.floor(((H - 1 - y) / Math.max(1, H - 1)) * N));
                let v = bin >= 0 ? powers[bin] : min;
                if (isNaN(v)) v = min;
                const c = powerToColor(v, min, max);
                const o = y * 4;
                col[o] = c[0]; col[o + 1] = c[1]; col[o + 2] = c[2]; col[o + 3] = 255;
            }
            for (let x = span.x0; x < span.x1; x++) {
                for (let y = 0; y < H; y++) {
                    const d = (y * W + x) * 4;
                    const o = y * 4;
                    img.data[d] = col[o];
                    img.data[d + 1] = col[o + 1];
                    img.data[d + 2] = col[o + 2];
                    img.data[d + 3] = 255;
                }
            }
        }
        ctx.putImageData(img, 0, 0);
        drawHighlight();
        renderWfOverlay();
    }

    // Transparent overlay over the waterfall: the frequency axis and the time
    // axis. Drawn after the data pixels, and redrawn on its own under a
    // drag-zoom band (no data re-render needed).
    function renderWfOverlay() {
        const canvas = $("avg-wf-overlay");
        canvas.getContext("2d").clearRect(0, 0, canvas.width, canvas.height);
        drawWfFreqAxis();
        drawWfTimeAxis();
    }

    // Vertical selector band + line at the selected time column.
    function drawHighlight() {
        const canvas = $("avg-wf");
        const W = canvas.width;
        const H = canvas.height;
        if (state.selRow < 0 || state.selRow >= state.wf.bucketCount) return;
        const ctx = canvas.getContext("2d");
        const span = colSpan(state.selRow, W);
        ctx.fillStyle = "rgba(255,255,255,0.10)";
        ctx.fillRect(span.x0, 0, span.x1 - span.x0, H);
        ctx.strokeStyle = "rgba(255,255,255,0.75)";
        ctx.lineWidth = 1;
        ctx.beginPath();
        ctx.moveTo(span.x0 + 0.5, 0);
        ctx.lineTo(span.x0 + 0.5, H);
        ctx.stroke();
    }

    // Detections are intentionally not drawn on the waterfall (red boxes
    // would clutter the averaged view); they are listed in the table below.

    // Pill-backed label on the overlay canvas (legible over data pixels).
    function drawPillLabel(ctx, text, x, y, align) {
        ctx.font = "10px -apple-system, sans-serif";
        ctx.textAlign = align || "left";
        const w = ctx.measureText(text).width;
        const bx = align === "right" ? x - w - 3 : align === "center" ? x - w / 2 - 3 : x - 3;
        ctx.fillStyle = "rgba(0,0,0,0.45)";
        ctx.fillRect(bx, y - 9, w + 6, 12);
        ctx.fillStyle = "rgba(255,255,255,0.75)";
        ctx.fillText(text, x, y);
    }

    // Frequency labels along the left edge: max at the top, min at the bottom
    // (leaves room for the time ticks at the very bottom).
    function drawWfFreqAxis() {
        const wf = state.wf;
        const n = wf && wf.freqs ? wf.freqs.length : 0;
        if (n < 2 || !isFinite(wf.freqs[0])) return;
        const canvas = $("avg-wf-overlay");
        const H = canvas.height;
        const ctx = canvas.getContext("2d");
        drawPillLabel(ctx, (wf.freqs[n - 1] / 1e6).toFixed(1) + " MHz", 4, 12);
        drawPillLabel(ctx, (wf.freqs[Math.floor(n / 2)] / 1e6).toFixed(1) + " MHz", 4, Math.round(H / 2));
        drawPillLabel(ctx, (wf.freqs[0] / 1e6).toFixed(1) + " MHz", 4, H - 16);
    }

    // Time ticks along the bottom edge, using the same X mapping as the stats
    // chart above so the two line up.
    function drawWfTimeAxis() {
        if (!state.wf || spanSec() <= 0) return;
        const canvas = $("avg-wf-overlay");
        const W = canvas.width;
        const H = canvas.height;
        const ctx = canvas.getContext("2d");
        const n = tickCount(W);
        const span = state.untilMs - state.sinceMs;
        for (let i = 1; i <= n; i++) {
            const label = fmtAxisTime(state.sinceMs + span * (i / n));
            const last = i === n;
            drawPillLabel(ctx, label, last ? W - 4 : (W / n) * i, H - 4, last ? "right" : "center");
        }
    }

    // Map a pixel column back to the row whose time span contains it (or the
    // row that started just before it when clicking a data gap). The latest
    // start at or before the click also covers a span extended by rowEndSec,
    // so a click selects the row painted there.
    function rowForPixelX(x) {
        const wf = state.wf;
        if (!wf || !wf.bucketCount) return -1;
        const W = $("avg-wf").width;
        const tSec = sinceSec() + (x / W) * spanSec();
        let best = 0;
        let bestStart = -Infinity;
        for (let i = 0; i < wf.bucketCount; i++) {
            const s = wf.stats[i];
            if (s.start_epoch <= tSec && s.start_epoch >= bestStart) {
                best = i;
                bestStart = s.start_epoch;
            }
        }
        return best;
    }

    // Adaptive tick density for the time axes (wider charts get more ticks).
    function tickCount(W) { return Math.max(4, Math.min(10, Math.round(W / 200))); }

    // Bottom-edge time ticks for the line charts (skip the left edge, which
    // holds the Y-unit label). Same X mapping as the waterfall.
    function drawTimeTicks(ctx, W, H) {
        const spanMs = state.untilMs - state.sinceMs;
        if (spanMs <= 0) return;
        ctx.fillStyle = "rgba(255,255,255,0.5)";
        ctx.font = "10px -apple-system, sans-serif";
        const n = tickCount(W);
        for (let i = 1; i <= n; i++) {
            const label = fmtAxisTime(state.sinceMs + spanMs * (i / n));
            ctx.textAlign = i === n ? "right" : "center";
            ctx.fillText(label, i === n ? W - 4 : (W / n) * i, H - 4);
        }
    }

    // Vertical white line at the selected bucket's start time, drawn on the
    // power and Bursts charts so the selection correlates across panels.
    function drawSelectionMarker(ctx, W, H) {
        const wf = state.wf;
        const spanMs = state.untilMs - state.sinceMs;
        if (!wf || spanMs <= 0 || state.selRow < 0 || state.selRow >= wf.bucketCount) return;
        const s = wf.stats[state.selRow];
        const x = ((s.start_epoch * 1000 - state.sinceMs) / spanMs) * W;
        if (x < 0 || x > W) return;
        // Clamp so a selection at the extreme right edge still lands on the
        // last pixel column instead of falling off the canvas.
        const px = Math.max(0, Math.min(W - 1, Math.round(x))) + 0.5;
        ctx.strokeStyle = "rgba(255,255,255,0.75)";
        ctx.lineWidth = 1;
        ctx.beginPath();
        ctx.moveTo(px, 0);
        ctx.lineTo(px, H);
        ctx.stroke();
    }

    // Shaded bands on the power chart marking where raw IQ was recorded. Each
    // spans the capture's [start, stop]; captures shorter than MIN_IQ_PX are
    // widened (kept centered) so a sub-300 ms file is still visible and
    // clickable. Records pixel rects in state.iqBands for click/hover hit-tests.
    const MIN_IQ_PX = 4;

    function drawIqBands(ctx, W, H) {
        state.iqBands = [];
        if (!state.showIq) return;
        const spanMs = state.untilMs - state.sinceMs;
        if (spanMs <= 0 || !state.iqCaptures || !state.iqCaptures.length) return;
        for (const cap of state.iqCaptures) {
            const s = new Date(cap.start_time).getTime();
            const e = new Date(cap.stop_time).getTime();
            if (!isFinite(s) || !isFinite(e)) continue;
            let x0 = ((s - state.sinceMs) / spanMs) * W;
            let x1 = ((e - state.sinceMs) / spanMs) * W;
            if (x1 < 0 || x0 > W) continue; // fully outside the visible range
            x0 = Math.max(0, x0);
            x1 = Math.min(W, x1);
            if (x1 - x0 < MIN_IQ_PX) {
                const mid = (x0 + x1) / 2;
                x0 = Math.max(0, Math.min(W - MIN_IQ_PX, mid - MIN_IQ_PX / 2));
                x1 = x0 + MIN_IQ_PX;
            }
            ctx.fillStyle = "rgba(48,209,88,0.14)"; // system green: "IQ available"
            ctx.fillRect(x0, 0, x1 - x0, H);
            ctx.fillStyle = "rgba(48,209,88,0.75)"; // stronger bottom marker bar
            ctx.fillRect(x0, H - 3, x1 - x0, 3);
            state.iqBands.push({ x0: x0, x1: x1, cap: cap });
        }
    }

    // The IQ band under a canvas x (with a small tolerance), or null. Narrowest
    // match wins so overlapping/adjacent captures stay individually selectable.
    function iqBandAt(x) {
        let best = null;
        for (const b of state.iqBands) {
            if (x >= b.x0 - 2 && x <= b.x1 + 2) {
                if (!best || (b.x1 - b.x0) < (best.x1 - best.x0)) best = b;
            }
        }
        return best;
    }

    // --- the power series ---

    // What the power chart draws. On a sensor: one series from its own
    // stats. In the fleet: one per shown sensor, in its fixed colour, from
    // /fleet/api/stats; the selected sensor is drawn last, on top.
    const SINGLE_COLOUR = { pwr: "#0071e3" };
    const SERIES_VALUE = {
        pwr: function (p) { return p.pwr_avg; },
    };

    function chartSeries(kind) {
        const getVal = SERIES_VALUE[kind];
        if (FLEET) {
            const shown = state.fleet.series.filter(function (s) { return !state.fleet.hidden.has(s.id); });
            shown.sort(function (a, b) {
                return (a.id === FLEET.selected) - (b.id === FLEET.selected);
            });
            return shown.map(function (s) {
                return { id: s.id, label: s.label, colour: s.colour, points: s.points || [], getVal: getVal };
            });
        }
        const points = state.stats && state.stats.points ? state.stats.points : [];
        return [{ id: null, label: kind === "pwr" ? "Avg" : "Kurtosis", colour: SINGLE_COLOUR[kind],
            points: points, getVal: getVal }];
    }

    function seriesRange(series) {
        let lo = Infinity, hi = -Infinity;
        for (const s of series) {
            for (const p of s.points) {
                const v = s.getVal(p);
                if (v != null) { lo = Math.min(lo, v); hi = Math.max(hi, v); }
            }
        }
        return { lo: lo, hi: hi };
    }

    // Points (the default) or a line plus point markers, markers only where
    // they stay legible; the thickness is the plot preference (plot-style.js).
    function drawSeries(ctx, s, X, Y, W) {
        const times = pointTimes(s.points);
        const style = window.RFObsPlot ? window.RFObsPlot.get() : { points: false, size: 2 };
        if (style.points) {
            ctx.fillStyle = s.colour;
            for (let i = 0; i < s.points.length; i++) {
                const v = s.getVal(s.points[i]);
                if (v != null) window.RFObsPlot.dot(ctx, X(times[i]), Y(v));
            }
            return;
        }
        ctx.beginPath();
        let started = false;
        for (let i = 0; i < s.points.length; i++) {
            const v = s.getVal(s.points[i]);
            if (v == null) { started = false; continue; }
            const x = X(times[i]);
            if (!started) { ctx.moveTo(x, Y(v)); started = true; }
            else { ctx.lineTo(x, Y(v)); }
        }
        ctx.strokeStyle = s.colour;
        ctx.lineWidth = style.size;
        ctx.stroke();
        if (!FLEET || s.points.length > W / 3) return;
        ctx.fillStyle = s.colour;
        for (let i = 0; i < s.points.length; i++) {
            const v = s.getVal(s.points[i]);
            if (v == null) continue;
            ctx.beginPath();
            ctx.arc(X(times[i]), Y(v), 2.5, 0, 2 * Math.PI);
            ctx.fill();
        }
    }

    // --- hover readout on the power chart ---

    // Hovering either chart sets state.hoverMs; both draw a crosshair there so
    // the two read against each other, and the hovered one shows a tooltip.
    // Points are snapped to only within HOVER_SNAP_PX, so a gap in the data
    // reads "No data" rather than the value from minutes away.
    const HOVER_SNAP_PX = 12;
    const pointTimesCache = new WeakMap();

    // Start times (ms) of a points array, parsed once per array.
    function pointTimes(points) {
        let times = pointTimesCache.get(points);
        if (!times) {
            times = points.map(function (p) { return Date.parse(p.start_time); });
            pointTimesCache.set(points, times);
        }
        return times;
    }

    // The point of ``points`` nearest state.hoverMs that has a value, as
    // {p, ms}, or null.
    function hoverPoint(points, getVal, W) {
        const spanMs = state.untilMs - state.sinceMs;
        if (state.hoverMs == null || !points.length || spanMs <= 0) return null;
        const times = pointTimes(points);
        const t = state.hoverMs;
        let lo = 0, hi = times.length - 1;
        while (lo < hi) { // first point at or after t (points are in time order)
            const mid = (lo + hi) >> 1;
            if (times[mid] < t) lo = mid + 1; else hi = mid;
        }
        let best = -1;
        let bestD = (HOVER_SNAP_PX / W) * spanMs;
        for (let i = lo; i < times.length && Math.abs(times[i] - t) <= bestD; i++) {
            if (getVal(points[i]) != null) { best = i; bestD = Math.abs(times[i] - t); break; }
        }
        for (let i = lo - 1; i >= 0 && t - times[i] <= bestD; i--) {
            if (getVal(points[i]) != null) { if (t - times[i] < bestD) best = i; break; }
        }
        return best < 0 ? null : { p: points[best], ms: times[best] };
    }

    // Dashed crosshair at the hovered time, with a dot on each series' point
    // there. One series: the crosshair snaps to its point; several: it stays
    // at the cursor (their windows need not line up).
    function drawHover(ctx, W, H, series, Y) {
        const spanMs = state.untilMs - state.sinceMs;
        if (state.hoverMs == null || spanMs <= 0) return;
        const hits = series.map(function (s) { return hoverPoint(s.points, s.getVal, W); });
        const X = function (ms) {
            return Math.max(0, Math.min(W - 1, Math.round(((ms - state.sinceMs) / spanMs) * W))) + 0.5;
        };
        const px = X(series.length === 1 && hits[0] ? hits[0].ms : state.hoverMs);
        ctx.save();
        ctx.strokeStyle = "rgba(255,255,255,0.35)";
        ctx.lineWidth = 1;
        ctx.setLineDash([3, 3]);
        ctx.beginPath();
        ctx.moveTo(px, 0);
        ctx.lineTo(px, H);
        ctx.stroke();
        ctx.restore();
        series.forEach(function (s, i) {
            const hit = hits[i];
            if (!hit) return;
            ctx.beginPath();
            ctx.arc(series.length === 1 ? px : X(hit.ms), Y(s.getVal(hit.p)), 4, 0, 2 * Math.PI);
            ctx.fillStyle = s.colour;
            ctx.fill();
            ctx.lineWidth = 2;
            ctx.strokeStyle = "#1a1a2e";
            ctx.stroke();
        });
    }

    // One time chart: background, optional IQ bands, grid, series, selection
    // marker, hover, axis labels.
    function renderTimeChart(canvasId, kind, opts) {
        const canvas = $(canvasId);
        const W = canvas.width;
        const H = canvas.height;
        const ctx = canvas.getContext("2d");
        ctx.clearRect(0, 0, W, H);
        ctx.fillStyle = "#1a1a2e";
        ctx.fillRect(0, 0, W, H);
        // IQ-availability highlights, drawn behind the grid/line so they read as
        // a background band. Recomputes the clickable pixel rects each render.
        if (opts.iqBands) drawIqBands(ctx, W, H);
        const series = chartSeries(kind);
        const spanMs = state.untilMs - state.sinceMs;
        let { lo, hi } = seriesRange(series);
        if (lo === Infinity || spanMs <= 0) {
            ctx.fillStyle = "rgba(255,255,255,0.4)";
            ctx.font = "12px -apple-system, sans-serif";
            ctx.textAlign = "center";
            ctx.fillText(FLEET && !state.fleet.loaded ? "Loading sensors..."
                : "No averaged windows in this range", W / 2, H / 2);
            return;
        }
        const pad = Math.max(opts.minPad, (hi - lo) * 0.1);
        const range = chartRange(lo, hi, pad, opts.loKey, opts.hiKey);
        lo = range.lo; hi = range.hi;
        const X = function (ms) { return ((ms - state.sinceMs) / spanMs) * W; };
        const Y = function (v) { return H - 2 - ((v - lo) / (hi - lo)) * (H - 4); };
        ctx.strokeStyle = "rgba(255,255,255,0.06)";
        ctx.lineWidth = 1;
        for (let i = 1; i < 5; i++) {
            const y = (H / 5) * i;
            ctx.beginPath(); ctx.moveTo(0, y); ctx.lineTo(W, y); ctx.stroke();
        }
        for (const s of series) drawSeries(ctx, s, X, Y, W);
        drawSelectionMarker(ctx, W, H);
        drawHover(ctx, W, H, series, Y);
        ctx.fillStyle = "rgba(255,255,255,0.5)";
        ctx.font = "10px -apple-system, sans-serif";
        ctx.textAlign = "left";
        ctx.fillText(opts.fmt(hi), 4, 12);
        ctx.fillText(opts.fmt(lo), 4, H - 4);
        drawTimeTicks(ctx, W, H);
    }

    function renderStatsChart() {
        renderTimeChart("avg-stats-canvas", "pwr", {
            iqBands: true, minPad: 2, loKey: "pwr_lo", hiKey: "pwr_hi",
            fmt: function (v) { return v.toFixed(0) + " dB"; },
        });
    }

    // --- the Bursts chart: burst counts per model over the range ---

    // A /api/detections/counts answer; {missing: true} when the sensor has no
    // such endpoint (an older version), null when it failed.
    async function readCounts(resp) {
        if (!resp) return null;
        if (resp.status === 404) return { missing: true };
        if (!resp.ok) return null;
        try { return await resp.json(); } catch (_) { return null; }
    }

    // The bucket under pixel x of the Bursts chart, or null.
    function burstAt(x, W) {
        const c = state.burstCounts;
        const spanMs = state.untilMs - state.sinceMs;
        if (!c || c.missing || !c.buckets || spanMs <= 0) return null;
        const ms = state.sinceMs + (x / W) * spanMs;
        const bms = c.bucket_sec * 1000;
        for (const b of c.buckets) {
            if (ms >= b.t * 1000 && ms < b.t * 1000 + bms) return b;
        }
        return null;
    }

    function renderBurstsLegend(stacks) {
        const el = $("avg-bursts-legend");
        if (!el) return;
        const totals = {};
        let unattributed = 0;
        for (const b of stacks.buckets) {
            for (const sg of b.segs) {
                if (sg.model) totals[sg.model] = (totals[sg.model] || 0) + sg.n;
                else unattributed += sg.n;
            }
        }
        const items = stacks.models.map(function (m) { return [m, m, totals[m] || 0]; });
        if (unattributed) items.push(["", "Unattributed", unattributed]);
        el.innerHTML = items.map(function (it) {
            return '<span class="avg-bursts-key"><span class="fleet-swatch" style="background:'
                + burstColour(it[0]) + ';"></span>' + escapeHtml(it[1]) + " "
                + '<span class="avg-bursts-n">' + it[2].toLocaleString() + "</span></span>";
        }).join("");
    }

    // Stacked bars per bucket on the page's time axis: one colour per model,
    // unattributed in grey on top, so a bar's height is the bucket's total.
    function renderBurstsChart() {
        const canvas = $("avg-bursts");
        const W = canvas.width;
        const H = canvas.height;
        const ctx = canvas.getContext("2d");
        ctx.clearRect(0, 0, W, H);
        ctx.fillStyle = "#1a1a2e";
        ctx.fillRect(0, 0, W, H);
        const c = state.burstCounts;
        const stacks = burstStacks(c && !c.missing ? c : null);
        renderBurstsLegend(stacks);
        const spanMs = state.untilMs - state.sinceMs;
        const message = function (text) {
            ctx.fillStyle = "rgba(255,255,255,0.4)";
            ctx.font = "12px -apple-system, sans-serif";
            ctx.textAlign = "center";
            ctx.fillText(text, W / 2, H / 2);
        };
        if (c && c.missing) { message("Not available on this sensor's version"); return; }
        if (!c) { message(FLEET && !state.fleet.loaded ? "Loading sensors..." : "No burst counts"); return; }
        if (!stacks.max || spanMs <= 0) {
            message("No bursts in range");
            drawSelectionMarker(ctx, W, H);
            drawTimeTicks(ctx, W, H);
            return;
        }
        const X = function (ms) { return ((ms - state.sinceMs) / spanMs) * W; };
        const top = stacks.max * 1.1;
        const Y = function (v) { return H - 2 - (v / top) * (H - 4); };
        ctx.strokeStyle = "rgba(255,255,255,0.06)";
        ctx.lineWidth = 1;
        for (let i = 1; i < 5; i++) {
            const y = (H / 5) * i;
            ctx.beginPath(); ctx.moveTo(0, y); ctx.lineTo(W, y); ctx.stroke();
        }
        // Hours before counted_since were too many to scan (see the
        // endpoint): shade them so a gap there does not read as "no bursts".
        if (c.counted_since != null && c.counted_since * 1000 > state.sinceMs) {
            const xc = Math.min(W, X(c.counted_since * 1000));
            ctx.fillStyle = "rgba(255,255,255,0.04)";
            ctx.fillRect(0, 0, xc, H);
            ctx.fillStyle = "rgba(255,255,255,0.4)";
            ctx.font = "11px -apple-system, sans-serif";
            ctx.textAlign = "center";
            if (xc > 140) ctx.fillText("Not counted", xc / 2, H / 2);
        }
        const bms = c.bucket_sec * 1000;
        for (const b of stacks.buckets) {
            const x0 = X(b.t * 1000);
            const x1 = X(b.t * 1000 + bms);
            if (x1 < 0 || x0 > W) continue;
            // At least one pixel wide, with a hairline gap when there is room.
            const w = Math.max(1, x1 - x0 - (x1 - x0 > 3 ? 1 : 0));
            for (const sg of b.segs) {
                ctx.fillStyle = burstColour(sg.model);
                const ya = Y(sg.y1);
                ctx.fillRect(x0, ya, w, Math.max(1, Y(sg.y0) - ya));
            }
        }
        drawSelectionMarker(ctx, W, H);
        if (state.hoverMs != null) {
            const px = Math.round(X(state.hoverMs)) + 0.5;
            ctx.save();
            ctx.strokeStyle = "rgba(255,255,255,0.35)";
            ctx.setLineDash([3, 3]);
            ctx.beginPath(); ctx.moveTo(px, 0); ctx.lineTo(px, H); ctx.stroke();
            ctx.restore();
        }
        ctx.fillStyle = "rgba(255,255,255,0.5)";
        ctx.font = "10px -apple-system, sans-serif";
        ctx.textAlign = "left";
        const per = c.bucket_sec >= 3600 ? (c.bucket_sec / 3600) + " h"
            : c.bucket_sec >= 60 ? (c.bucket_sec / 60) + " min" : c.bucket_sec + " s";
        ctx.fillText(Math.round(top).toLocaleString() + " per " + per, 4, 12);
        ctx.fillText("0", 4, H - 4);
        drawTimeTicks(ctx, W, H);
    }

    // Hover readout: the bucket's time, each model's count, and the total.
    function setupBurstsHover(canvas, tip) {
        const hide = function () {
            tip.style.display = "none";
            if (state.hoverMs != null) setHover(null);
        };
        canvas.addEventListener("mousemove", function (e) {
            if (e.buttons & 1) { hide(); return; }
            const spanMs = state.untilMs - state.sinceMs;
            const c = state.burstCounts;
            if (!c || c.missing || spanMs <= 0) { hide(); return; }
            const rect = canvas.getBoundingClientRect();
            const xCss = e.clientX - rect.left;
            const x = xCss * (canvas.width / rect.width);
            setHover(state.sinceMs + (x / canvas.width) * spanMs);
            const b = burstAt(x, canvas.width);
            if (!b) {
                showTip(tip, rect, xCss, [new Date(state.hoverMs).toLocaleString(), "No bursts"]);
                return;
            }
            const lines = [new Date(b.t * 1000).toLocaleString()];
            let total = b.unattributed || 0;
            for (const m of c.models) {
                const n = b.models[m];
                if (!n) continue;
                total += n;
                lines.push({ colour: burstColour(m), text: m + "  " + n.toLocaleString() });
            }
            if (b.unattributed) {
                lines.push({ colour: burstColour(""), text: "Unattributed  " + b.unattributed.toLocaleString() });
            }
            lines.push("Total  " + total.toLocaleString());
            showTip(tip, rect, xCss, lines);
        });
        canvas.addEventListener("mouseleave", hide);
    }

    function selectedPowers() {
        const wf = state.wf;
        if (!wf || state.selRow < 0 || state.selRow >= wf.bucketCount) return null;
        return wf.rows[state.selRow];
    }

    function renderPSD() {
        const canvas = $("avg-psd");
        const W = canvas.width;
        const H = canvas.height;
        const ctx = canvas.getContext("2d");
        const wf = state.wf;
        const powers = selectedPowers();
        if (!wf || !powers || powers.every(isNaN)) {
            ctx.clearRect(0, 0, W, H);
            ctx.fillStyle = "#1a1a2e";
            ctx.fillRect(0, 0, W, H);
            ctx.fillStyle = "rgba(255,255,255,0.4)";
            ctx.font = "12px -apple-system, sans-serif";
            ctx.textAlign = "center";
            ctx.fillText("No PSD in this bucket (empty or pruned by retention)", W / 2, H / 2);
            return;
        }
        const range = psdRange();
        drawPSD(ctx, W, H, powers, wf.freqs, range.min, range.max, state.crosshairBin, null, "dBFS",
            FLEET ? FLEET.colour : undefined);
    }

    function renderBucketStats() {
        const wf = state.wf;
        const el = $("avg-bucket-stats");
        if (!wf || state.selRow < 0 || state.selRow >= wf.bucketCount) { el.innerHTML = ""; return; }
        const s = wf.stats[state.selRow];
        const start = new Date(s.start_epoch * 1000);
        const dur = s.duration_sec;
        const rows = [
            "Time: " + start.toLocaleString(),
            "Span: " + (dur >= 60 ? (dur / 60).toFixed(1) + " min" : dur.toFixed(1) + " s"),
            "Windows: " + Math.round(s.count),
            "Avg: " + s.pwr_avg.toFixed(1) + " dB",
            "Max: " + s.pwr_max.toFixed(1) + " dB",
            "Median: " + s.pwr_median.toFixed(1) + " dB",
            "Std: " + s.pwr_std.toFixed(2),
            "Kurtosis: " + s.kurtosis.toFixed(2),
        ];
        el.innerHTML = rows.map(function (r) { return "<span>" + r + "</span>"; }).join("");
    }

    function updateWfLabel() {
        const wf = state.wf;
        const m = wf.meta;
        const isRaw = wf.isRaw;
        if (isRaw) {
            $("avg-wf-label").textContent =
                Math.round(m.total_windows) + " windows, no averaging (raw rows)";
        } else {
            $("avg-wf-label").textContent =
                Math.round(m.total_windows) + " windows, " + wf.bucketCount + " buckets "
                + (m.bucket_sec >= 60 ? "(" + (m.bucket_sec / 60).toFixed(1) + " min/row)"
                    : "(" + m.bucket_sec.toFixed(1) + " s/row)");
        }
    }

    // --- drag-to-zoom (grafana-style) ---

    // Drag a horizontal band on a time-domain chart to zoom the whole page to
    // that absolute range (Now turns off). A sub-threshold drag is a plain
    // click: on the waterfall that selects a time column via onClick.
    // listenEl receives the mouse events; paintEl is the canvas the selection
    // band is drawn on (the transparent overlay for the waterfall).
    function attachDragZoom(listenEl, paintEl, redraw, onClick) {
        let drag = null;
        const xOf = function (e) {
            const r = listenEl.getBoundingClientRect();
            const x = (e.clientX - r.left) * (listenEl.width / r.width);
            return Math.max(0, Math.min(listenEl.width, x));
        };
        const paint = function () {
            redraw();
            const ctx = paintEl.getContext("2d");
            const x0 = Math.min(drag.x0, drag.x1);
            const x1 = Math.max(drag.x0, drag.x1);
            ctx.fillStyle = "rgba(255,255,255,0.14)";
            ctx.fillRect(x0, 0, x1 - x0, paintEl.height);
            ctx.strokeStyle = "rgba(255,255,255,0.6)";
            ctx.lineWidth = 1;
            ctx.strokeRect(x0 + 0.5, 0.5, Math.max(1, x1 - x0 - 1), paintEl.height - 1);
        };
        const onMove = function (e) {
            if (!drag) return;
            drag.x1 = xOf(e);
            paint();
        };
        const onUp = function () {
            document.removeEventListener("mousemove", onMove);
            document.removeEventListener("mouseup", onUp);
            if (!drag) return;
            const d = drag;
            drag = null;
            const x0 = Math.min(d.x0, d.x1);
            const x1 = Math.max(d.x0, d.x1);
            if (x1 - x0 < 8) { // sub-threshold drag: a plain click
                redraw();
                if (onClick) onClick(x0);
                return;
            }
            const spanMs = state.untilMs - state.sinceMs;
            if (spanMs <= 0) { redraw(); return; }
            const t0 = state.sinceMs + (x0 / listenEl.width) * spanMs;
            const t1 = state.sinceMs + (x1 / listenEl.width) * spanMs;
            if (t1 - t0 < 5000) { redraw(); return; } // ignore degenerate <5 s zooms
            pushRangeHistory();
            state.sinceMs = t0;
            state.untilMs = t1;
            state.spanMs = t1 - t0;
            state.activePreset = null;
            markPresetButtons();
            setLive(false);
            setStale(true);
            loadAll(false);
        };
        listenEl.addEventListener("mousedown", function (e) {
            if (e.button !== 0 || !state.wf || spanSec() <= 0) return;
            drag = { x0: xOf(e), x1: xOf(e) };
            document.addEventListener("mousemove", onMove);
            document.addEventListener("mouseup", onUp);
            e.preventDefault();
        });
    }

    // --- interaction ---

    function selectRow(idx) {
        const wf = state.wf;
        if (!wf) return;
        idx = Math.max(0, Math.min(wf.bucketCount - 1, idx));
        state.selRow = idx;
        state.followLatest = (idx === wf.bucketCount - 1);
        $("avg-slider").value = String(idx);
        const s = wf.stats[idx];
        $("avg-time").textContent = s ? new Date(s.start_epoch * 1000).toLocaleString() : "--";
        renderWaterfall();
        renderStatsChart();
        renderBurstsChart();
        renderPSD();
        renderBucketStats();
    }

    // The IQ switch on the power chart. Off hides the bands, which also makes
    // them unclickable (no rects to hit-test).
    const IQ_PREF_KEY = "rfobs.dashboard.showIq";

    function setupIqToggle() {
        const box = $("avg-iq-toggle");
        if (!box) return;
        try {
            if (localStorage.getItem(IQ_PREF_KEY) === "0") state.showIq = false;
        } catch (_) { /* storage unavailable: default on */ }
        box.checked = state.showIq;
        $("avg-iq-legend").style.display = state.showIq ? "" : "none";
        box.addEventListener("change", function () {
            state.showIq = box.checked;
            try { localStorage.setItem(IQ_PREF_KEY, box.checked ? "1" : "0"); } catch (_) { /* not saved */ }
            $("avg-iq-legend").style.display = state.showIq ? "" : "none";
            const tip = $("avg-stats-tooltip");
            if (tip) tip.style.display = "none";
            renderStatsChart();
        });
    }

    function setHover(ms) {
        state.hoverMs = ms;
        renderStatsChart();
        renderBurstsChart();
    }

    // Tooltip text, one line per entry, placed beside the cursor and flipped
    // to its left near the right edge. An entry is a string, or {text, colour}
    // for a line with a colour swatch (one per sensor in the fleet).
    function showTip(tip, rect, x, lines) {
        tip.textContent = "";
        lines.forEach(function (line, i) {
            if (i) tip.appendChild(document.createElement("br"));
            if (typeof line === "string") {
                tip.appendChild(document.createTextNode(line));
                return;
            }
            const sw = document.createElement("span");
            sw.className = "fleet-swatch";
            sw.style.background = line.colour;
            tip.appendChild(sw);
            tip.appendChild(document.createTextNode(line.text));
        });
        tip.style.display = "block";
        const w = tip.offsetWidth;
        tip.style.left = (x + 12 + w <= rect.width ? x + 12 : Math.max(0, x - 12 - w)) + "px";
        tip.style.top = "4px";
    }

    // Hover readout on a time chart: the date-time and value of the nearest
    // point of each series (in the fleet, a line per sensor). withIq adds the
    // IQ capture under the cursor (power chart only).
    function setupHover(canvas, tip, kind, fmtVal, withIq) {
        const hide = function () {
            tip.style.display = "none";
            if (withIq) canvas.style.cursor = "crosshair";
            if (state.hoverMs != null) setHover(null);
        };
        canvas.addEventListener("mousemove", function (e) {
            // A drag-zoom repaints the chart with its band; keep out of its way.
            if (e.buttons & 1) { hide(); return; }
            const series = chartSeries(kind);
            const spanMs = state.untilMs - state.sinceMs;
            const any = series.some(function (s) { return s.points.length; });
            if (!any || spanMs <= 0) { hide(); return; }
            const rect = canvas.getBoundingClientRect();
            const xCss = e.clientX - rect.left;
            const x = xCss * (canvas.width / rect.width);
            setHover(state.sinceMs + (x / canvas.width) * spanMs);
            let lines;
            if (!FLEET) {
                const s = series[0];
                const hit = hoverPoint(s.points, s.getVal, canvas.width);
                lines = hit
                    ? [new Date(hit.ms).toLocaleString(), fmtVal(s.getVal(hit.p))]
                    : [new Date(state.hoverMs).toLocaleString(), "No data"];
            } else {
                lines = [new Date(state.hoverMs).toLocaleString()];
                // Selected sensor first, then the rest in their order.
                const ordered = series.slice().reverse();
                for (const s of ordered) {
                    const hit = hoverPoint(s.points, s.getVal, canvas.width);
                    lines.push({ colour: s.colour,
                        text: s.label + "  " + (hit ? fmtVal(s.getVal(hit.p)) : "No data") });
                }
            }
            if (withIq) {
                const b = iqBandAt(x);
                canvas.style.cursor = b ? "pointer" : "crosshair";
                if (b) {
                    const d = b.cap.duration_sec;
                    const dur = d == null ? "" : (d >= 1 ? d.toFixed(1) + " s" : Math.round(d * 1000) + " ms");
                    lines.push("IQ " + b.cap.filename + (dur ? " (" + dur + ")" : "") + ", click to open");
                }
            }
            showTip(tip, rect, xCss, lines);
        });
        canvas.addEventListener("mouseleave", hide);
    }

    function setupSlider() {
        const slider = $("avg-slider");
        slider.addEventListener("input", function () { selectRow(parseInt(slider.value, 10)); });
        // Drag-to-zoom on the time-domain charts; a plain (sub-threshold)
        // click on the waterfall keeps its select-a-time-column behavior.
        // On the power chart a plain click over an IQ-availability band opens
        // that capture in the Captures page.
        const statsCanvas = $("avg-stats-canvas");
        attachDragZoom(statsCanvas, statsCanvas, renderStatsChart, function (x) {
            const b = iqBandAt(x);
            if (!b) return;
            const file = encodeURIComponent(b.cap.filename);
            // In the fleet, the fleet's Captures page, on that sensor's capture.
            window.location.href = FLEET
                ? "/captures?sensor=" + encodeURIComponent(FLEET.selected) + "&file=" + file
                : "/captures/?file=" + file;
        });
        attachDragZoom($("avg-bursts"), $("avg-bursts"), renderBurstsChart, null);
        setupHover(statsCanvas, $("avg-stats-tooltip"), "pwr",
            function (v) { return (FLEET ? "" : "Avg ") + v.toFixed(1) + " dB"; }, true);
        setupBurstsHover($("avg-bursts"), $("avg-bursts-tooltip"));
        attachDragZoom($("avg-wf"), $("avg-wf-overlay"), renderWfOverlay, function (x) {
            const idx = rowForPixelX(x);
            if (idx >= 0) selectRow(idx);
        });
        const psd = $("avg-psd");
        psd.addEventListener("mousemove", function (e) {
            const wf = state.wf;
            const powers = selectedPowers();
            if (!wf || !powers || powers.every(isNaN)) return;
            const rect = psd.getBoundingClientRect();
            const scaleX = psd.width / rect.width;
            const x = (e.clientX - rect.left) * scaleX;
            const N = wf.freqs.length;
            state.crosshairBin = Math.min(N - 1, Math.max(0, Math.floor((x / psd.width) * N)));
            const freq = wf.freqs[state.crosshairBin] || 0;
            const power = powers[state.crosshairBin] || 0;
            const tip = $("avg-psd-tooltip");
            tip.style.display = "block";
            tip.textContent = (freq / 1e6).toFixed(2) + " MHz  " + power.toFixed(1) + " dBFS";
            tip.style.left = Math.min(x + 10, rect.width - 160) + "px";
            tip.style.top = "4px";
            renderPSD();
        });
        psd.addEventListener("mouseleave", function () {
            state.crosshairBin = -1;
            $("avg-psd-tooltip").style.display = "none";
            renderPSD();
        });
    }

    function setupControls() {
        $("avg-apply").addEventListener("click", function () {
            const s = fromLocalInput($("avg-since").value);
            const u = fromLocalInput($("avg-until").value);
            if (!s || !u || s.getTime() >= u.getTime()) {
                $("avg-status").textContent = "Invalid range: start must be before end";
                return;
            }
            clearPeakMode();
            pushRangeHistory();
            state.sinceMs = s.getTime();
            state.untilMs = u.getTime();
            state.spanMs = state.untilMs - state.sinceMs;
            state.activePreset = null;
            markPresetButtons();
            setLive(false);
            closePicker();
            setStale(true);
            loadAll(false);
        });
        $("avg-now").addEventListener("click", function () {
            if (state.live) { setLive(false); return; }
            clearPeakMode();
            pushRangeHistory();
            state.followLatest = true;
            setStale(true);
            setLive(true);
        });
        $("avg-back").addEventListener("click", function () { navRange(state.rangeBack, state.rangeFwd); });
        $("avg-fwd").addEventListener("click", function () { navRange(state.rangeFwd, state.rangeBack); });
        $("avg-refresh").addEventListener("click", function () {
            if (state.live) { setStale(true); pollTick(true); }
            else reload();
        });
        $("avg-picker-btn").addEventListener("click", function (e) {
            e.stopPropagation();
            if (state.pickerOpen) closePicker();
            else { closePeaks(); openPicker(); }
        });
        $("avg-picker").addEventListener("click", function (e) { e.stopPropagation(); });
        $("avg-peaks-btn").addEventListener("click", function (e) {
            e.stopPropagation();
            if (state.peaks.open) closePeaks();
            else { closePicker(); openPeaks(); }
        });
        $("avg-peaks-panel").addEventListener("click", function (e) { e.stopPropagation(); });
        $("avg-peaks-panel").addEventListener("click", function (e) {
            const b = e.target.closest("button[data-peaks-lookback], button[data-peaks-window]," +
                " button[data-peaks-count], button[data-peaks-metric]");
            if (!b) return;
            const d = b.dataset;
            if (d.peaksLookback) state.peaks.lookback = d.peaksLookback;
            if (d.peaksWindow) state.peaks.windowSec = Number(d.peaksWindow);
            if (d.peaksCount) state.peaks.count = Number(d.peaksCount);
            if (d.peaksMetric) state.peaks.metric = d.peaksMetric;
            markPeaksButtons();
            loadPeaks();
        });
        $("avg-peaks-list").addEventListener("click", function (e) {
            const row = e.target.closest(".avg-peaks-item");
            if (row) pickPeak(Number(row.dataset.peakRank));
        });
        $("avg-peaks-prev").addEventListener("click", function (e) {
            e.stopPropagation();
            stepPeak(-1);
        });
        $("avg-peaks-next").addEventListener("click", function (e) {
            e.stopPropagation();
            stepPeak(1);
        });
        for (const key in SCALE_FIELDS) {
            const el = $(SCALE_FIELDS[key]);
            el.addEventListener("focus", function () { fillScaleFromAuto(el, key); });
            el.addEventListener("input", function () {
                delete el.dataset.autofilled;
                previewScaleInputs();
            });
            el.addEventListener("change", applyScaleInputs);
            el.addEventListener("blur", function () {
                if (el.dataset.autofilled) { delete el.dataset.autofilled; el.value = ""; }
            });
        }
        document.addEventListener("click", function () {
            if (state.pickerOpen) closePicker();
            if (state.peaks.open) closePeaks();
        });
        document.addEventListener("keydown", function (e) {
            if (e.key !== "Escape") return;
            if (state.pickerOpen) closePicker();
            if (state.peaks.open) closePeaks();
        });
        document.querySelectorAll("[data-preset]").forEach(function (btn) {
            btn.addEventListener("click", function () {
                clearPeakMode();
                pushRangeHistory();
                state.activePreset = btn.dataset.preset;
                state.spanMs = PRESET_MS[btn.dataset.preset] || DAY_MS;
                state.followLatest = true;
                markPresetButtons();
                updateRangeLabel();
                closePicker();
                setStale(true);
                if (state.live) pollTick(true); // reload immediately on the new span
                else setLive(true);         // setLive polls right away
            });
        });
        // Tuning filters apply immediately, grafana-style.
        ["avg-center", "avg-samplerate", "avg-gain"].forEach(function (id) {
            $(id).addEventListener("change", reload);
        });
        document.addEventListener("visibilitychange", function () {
            if (!document.hidden && state.live) pollTick(false);
        });
        $("avg-hint").textContent =
            "PSD blobs are pruned after the configured retention window (DB_RETENTION_DAYS); "
            + "stats and detections are kept indefinitely. Ranges beyond the retention window "
            + "show stats and detections only.";
    }

    // --- tuning selects ---

    // Fill the tuning selects from a sensor's /api/averaged/configs and pick
    // ``tuning`` ({center, rate, gain}), or the sensor's latest tuning.
    function applyConfigs(data, tuning) {
        const configs = (data && data.configs) || [];
        const uniq = function (key) {
            return [...new Set(configs.map(function (c) { return c[key]; }))].sort(function (a, b) { return a - b; });
        };
        fillSelect("avg-center", uniq("sdr_center_freq_hz"), function (v) { return (v / 1e6).toFixed(1) + " MHz"; }, String);
        fillSelect("avg-samplerate", uniq("sample_rate_hz"), function (v) { return (v / 1e6).toFixed(0) + " MHz"; }, String);
        fillSelect("avg-gain", uniq("gain_db"), function (v) { return v + " dB"; }, String);
        const t = tuning || latestTuning(data);
        setSelectValue("avg-center", t.center);
        setSelectValue("avg-samplerate", t.rate);
        setSelectValue("avg-gain", t.gain);
    }

    function latestTuning(data) {
        const l = data && data.latest;
        return l
            ? { center: String(l.sdr_center_freq_hz), rate: String(l.sample_rate_hz), gain: String(l.gain_db) }
            : { center: "", rate: "", gain: "" };
    }

    // --- fleet: switching sensors without waiting ---
    //
    // The page keeps every sensor's data for the shown range, refreshing the
    // sensors not shown in the background (at most every FLEET_STATS_MS), so
    // a sensor button swaps the charts at once and then refreshes that sensor.

    const fleetData = {};  // id -> {configs, tuning, data}

    function sensorEntry(id) {
        if (!fleetData[id]) fleetData[id] = { configs: null, tuning: null, data: null };
        return fleetData[id];
    }

    function sensorBase(id) {
        return "/fleet/s/" + encodeURIComponent(id);
    }

    function rangeKey() {
        return state.live ? "live|" + state.spanMs : state.sinceMs + "|" + state.untilMs;
    }

    async function sensorConfigs(id) {
        const e = sensorEntry(id);
        if (!e.configs) {
            try {
                const r = await fetch(sensorBase(id) + "/api/averaged/configs");
                if (r.ok) e.configs = await r.json();
            } catch (_) { /* try again next time */ }
        }
        return e.configs;
    }

    async function prefetchOthers(force) {
        if (!FLEET || FLEET.sensors.length < 2) return;
        const key = rangeKey();
        const now = Date.now();
        if (!force && state.fleet.prefetchKey === key && now - state.fleet.prefetchAt < FLEET_STATS_MS) return;
        state.fleet.prefetchKey = key;
        state.fleet.prefetchAt = now;
        let since = state.sinceMs, until = state.untilMs;
        if (state.live) {
            until = Math.ceil(now / FLEET_STATS_MS) * FLEET_STATS_MS;
            since = until - state.spanMs;
        }
        await Promise.all(FLEET.sensors.map(async function (s) {
            if (s.id === FLEET.selected) return;
            const e = sensorEntry(s.id);
            const cfg = await sensorConfigs(s.id);
            if (!e.tuning) e.tuning = latestTuning(cfg);
            const qs = rangeParams(e.tuning, since, until).toString();
            const base = sensorBase(s.id);
            // Counts at most every COUNTS_POLL_MS per sensor, as on a live poll.
            const kept = e.data && e.data.key === key ? e.data : null;
            const fetchCounts = countsDue(!!kept, kept ? kept.countsAtMs : null, now);
            try {
                const rs = await Promise.all([
                    fetch(base + "/api/averaged/waterfall?" + qs),
                    fetch(base + "/api/averaged/stats?" + qs),
                    fetchCounts ? fetch(base + "/api/detections/counts?" + qs) : Promise.resolve(null),
                    fetch(base + "/api/iq-captures?" + qs),
                ]);
                if (!rs[0].ok) return;
                const wf = parseWaterfall(await rs[0].arrayBuffer());
                const stats = rs[1].ok ? await rs[1].json() : null;
                let counts = fetchCounts ? await readCounts(rs[2]) : null;
                let countsAtMs = fetchCounts ? Date.now() : null;
                if (kept && (!fetchCounts || !counts)) {
                    counts = kept.burstCounts;
                    countsAtMs = kept.countsAtMs;
                }
                const iq = rs[3].ok ? (await rs[3].json()).captures : [];
                // Shown meanwhile (its own load is fresher), or a new range.
                if (s.id === FLEET.selected || rangeKey() !== key) return;
                e.data = { key: key, wf: wf, stats: stats, burstCounts: counts, countsAtMs: countsAtMs,
                    iqCaptures: iq || [] };
            } catch (_) { /* the next round retries */ }
        }));
    }

    // Show a sensor's kept data (newest row selected).
    function showData(d, label) {
        state.wf = d.wf;
        state.stats = d.stats;
        state.burstCounts = d.burstCounts;
        state.countsAtMs = null;
        state.iqCaptures = d.iqCaptures;
        state.followLatest = true;
        const slider = $("avg-slider");
        slider.min = "0";
        slider.max = String(Math.max(0, state.wf.bucketCount - 1));
        let last = Math.max(0, state.wf.bucketCount - 1);
        while (last > 0 && state.wf.stats[last].count === 0) last--;
        state.selRow = last;
        slider.value = String(last);
        $("avg-time").textContent = state.wf.bucketCount
            ? new Date(state.wf.stats[last].start_epoch * 1000).toLocaleString() : "";
        $("avg-updated").textContent = label;
        renderAll();
    }

    // Nothing kept for this sensor yet: empty charts until its load lands.
    function showNothing(name) {
        state.wf = null;
        state.stats = null;
        state.burstCounts = null;
        state.countsAtMs = null;
        state.iqCaptures = [];
        const c = $("avg-wf");
        const ctx = c.getContext("2d");
        ctx.fillStyle = "#1a1a2e";
        ctx.fillRect(0, 0, c.width, c.height);
        ctx.fillStyle = "rgba(255,255,255,0.4)";
        ctx.font = "12px -apple-system, sans-serif";
        ctx.textAlign = "center";
        ctx.fillText("Loading " + name + "...", c.width / 2, c.height / 2);
        $("avg-wf-label").textContent = "";
        $("avg-time").textContent = "";
        $("avg-updated").textContent = "";
        renderPSD();
        renderBucketStats();
        renderStatsChart();
        renderBurstsChart();
    }

    function markSensorButtons() {
        document.querySelectorAll(".fleet-sensor-btn").forEach(function (b) {
            const on = b.dataset.id === FLEET.selected;
            b.classList.toggle("selected", on);
            b.setAttribute("aria-pressed", on ? "true" : "false");
        });
    }

    async function selectSensor(id) {
        if (!FLEET || id === FLEET.selected) return;
        const next = FLEET.sensors.find(function (s) { return s.id === id; });
        if (!next) return;
        // Keep what this sensor shows, for switching back.
        const cur = sensorEntry(FLEET.selected);
        cur.tuning = currentTuning();
        if (state.wf) {
            cur.data = { key: rangeKey(), wf: state.wf, stats: state.stats,
                burstCounts: state.burstCounts, iqCaptures: state.iqCaptures };
        }
        // Drop the old sensor's load in flight.
        state.loadSeq++;
        if (state.loadAbort) state.loadAbort.abort();
        state.loadAbort = null;
        state.loading = false;
        state.inc = null;

        FLEET.selected = id;
        FLEET.apiBase = sensorBase(id);
        FLEET.sensorUrl = next.base_url;
        FLEET.colour = next.colour;
        API = FLEET.apiBase;
        markSensorButtons();
        document.querySelectorAll(".fleet-tag .fleet-swatch").forEach(function (el) { el.style.background = next.colour; });
        document.querySelectorAll(".fleet-name").forEach(function (el) { el.textContent = next.label; });
        try {
            const url = new URL(window.location.href);
            url.searchParams.set("sensor", id);
            history.replaceState(history.state, "", url.toString());
        } catch (_) { /* the URL keeps the old sensor */ }

        const e = sensorEntry(id);
        if (e.configs) applyConfigs(e.configs, e.tuning);
        // Kept data is at most FLEET_STATS_MS old: show it as is and refresh
        // quietly. Otherwise the charts are marked stale until the load lands.
        const kept = e.data && e.data.key === rangeKey();
        if (kept) {
            showData(e.data, "Updating...");
        } else {
            showNothing(next.label);
            await restoreFromCache();  // this browser's last copy, if any
            if (FLEET.selected !== id) return;
        }
        if (!e.configs) {
            const cfg = await sensorConfigs(id);
            if (FLEET.selected !== id) return;
            applyConfigs(cfg, e.tuning);
        }
        setStale(!kept);
        loadAll(true, false);
    }

    function setupSensorButtons() {
        const bar = $("fleet-sensors");
        if (!FLEET || !bar) return;
        bar.addEventListener("click", function (e) {
            const btn = e.target.closest(".fleet-sensor-btn");
            if (btn) selectSensor(btn.dataset.id);
        });
    }

    // --- boot ---

    async function boot() {
        setupControls();
        setupSlider();
        setupFleetLegends();
        setupSensorButtons();
        setupIqToggle();
        if (window.RFObsPlot) {
            window.RFObsPlot.onChange(function () { renderStatsChart(); renderBurstsChart(); });
        }
        fitCanvases();
        let resizeTimer = null;
        const refit = function () {
            if (resizeTimer) clearTimeout(resizeTimer);
            resizeTimer = setTimeout(function () {
                fitCanvases();
                if (state.wf) renderAll();
            }, 150);
        };
        window.addEventListener("resize", function () {
            if (state.peaks.open) positionPeaksPanel();
            refit();
        });
        // The charts fill their cards, so a card can change size without the
        // window doing so (the PSD card's stats line wraps on its first
        // render, say): refit whenever a chart's displayed size changes.
        if (window.ResizeObserver) {
            const ro = new ResizeObserver(function () {
                const off = ["avg-stats-canvas", "avg-wf", "avg-psd", "avg-bursts"].some(function (id) {
                    const c = $(id);
                    return c.width !== Math.max(64, Math.round(c.clientWidth))
                        || c.height !== Math.max(64, Math.round(c.clientHeight));
                });
                if (off) refit();
            });
            ["avg-stats-canvas", "avg-wf", "avg-psd", "avg-bursts"].forEach(function (id) { ro.observe($(id)); });
        }
        // The page embeds the configs and prefs (no round trips before the
        // first data request); fetch whatever it did not carry.
        let bootData = {};
        try { bootData = JSON.parse($("avg-boot").textContent) || {}; } catch (_) { /* fetch below */ }
        try {
            const data = bootData.configs || await (await fetch(API + "/api/averaged/configs")).json();
            applyConfigs(data, null);
            if (FLEET) sensorEntry(FLEET.selected).configs = data;
        } catch (_) { /* configs are optional; defaults stay All */ }
        try {
            let doc = bootData.prefs || null;
            if (!doc) {
                const pr = await fetch("/api/ui-prefs");
                if (pr.ok) doc = await pr.json();
            }
            if (doc) {
                const s = doc && doc.scale ? doc.scale : {};
                for (const key in SCALE_FIELDS) {
                    if (typeof s[key] === "number" && isFinite(s[key])) state.scale[key] = s[key];
                }
            }
        } catch (_) { /* prefs are optional; defaults stay auto */ }
        syncScaleInputs();
        markPresetButtons();
        updateNavButtons();
        const restored = await restoreFromCache();
        setLive(true, restored); // default: sliding "Now" window, polled every POLL_MS
    }

    if (document.readyState === "loading") {
        document.addEventListener("DOMContentLoaded", boot);
    } else {
        boot();
    }
})();
