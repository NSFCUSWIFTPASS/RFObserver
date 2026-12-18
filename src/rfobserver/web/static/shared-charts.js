/**
 * Shared chart rendering functions for RFObserver.
 * Used by both the live dashboard and the capture viewer.
 */

// Viridis-like color map: power value → [r, g, b]
function powerToColor(val, min, max) {
    let t = (val - min) / (max - min);
    t = Math.max(0, Math.min(1, t));
    const r = Math.floor(t < 0.5 ? t * 2 * 80 : 80 + (t - 0.5) * 2 * 175);
    const g = Math.floor(t < 0.25 ? t * 4 * 20 : t < 0.75 ? 20 + (t - 0.25) * 2 * 235 : 255);
    const b = Math.floor(t < 0.5 ? 80 + (1 - t * 2) * 175 : t < 0.75 ? 80 - (t - 0.5) * 4 * 80 : 0);
    return [r, g, b];
}

/**
 * Draw a PSD line chart with optional crosshair.
 * @param {CanvasRenderingContext2D} ctx
 * @param {number} W - canvas width
 * @param {number} H - canvas height
 * @param {number[]} powers - power values per bin
 * @param {number[]} frequencies - frequency values per bin (Hz)
 * @param {number} min - dynamic range minimum (dBFS)
 * @param {number} max - dynamic range maximum (dBFS)
 * @param {number} crosshairBin - bin index for crosshair (-1 = none)
 * @param {number|null} triggerLevel - absolute dBFS level for trigger line (null = hidden)
 * @param {string} [unit] - Y-axis unit label (default "dBFS"; "dBm/Hz" when calibrated)
 * @param {string} [colour] - trace colour as "#rrggbb" (default system blue; the
 *     fleet passes the sensor's colour)
 */
function drawPSD(ctx, W, H, powers, frequencies, min, max, crosshairBin, triggerLevel, unit, colour) {
    const hex = /^#[0-9a-f]{6}$/i.test(colour || "") ? colour : "#0071e3";
    const rgb = [1, 3, 5].map(function (i) { return parseInt(hex.slice(i, i + 2), 16); }).join(",");
    ctx.clearRect(0, 0, W, H);
    ctx.fillStyle = "#1a1a2e";
    ctx.fillRect(0, 0, W, H);

    ctx.strokeStyle = "rgba(255,255,255,0.06)";
    ctx.lineWidth = 1;
    for (let i = 1; i < 5; i++) {
        const y = (H / 5) * i;
        ctx.beginPath(); ctx.moveTo(0, y); ctx.lineTo(W, y); ctx.stroke();
    }

    const N = powers.length;
    if (N === 0) return;

    // Gradient fill
    ctx.beginPath();
    ctx.moveTo(0, H);
    for (let i = 0; i < N; i++) {
        const x = (i / (N - 1)) * W;
        const y = H - ((powers[i] - min) / (max - min)) * H;
        ctx.lineTo(x, Math.max(0, Math.min(H, y)));
    }
    ctx.lineTo(W, H);
    ctx.closePath();
    const grad = ctx.createLinearGradient(0, 0, 0, H);
    grad.addColorStop(0, "rgba(" + rgb + ",0.3)");
    grad.addColorStop(1, "rgba(" + rgb + ",0.02)");
    ctx.fillStyle = grad;
    ctx.fill();

    // Line
    ctx.beginPath();
    for (let i = 0; i < N; i++) {
        const x = (i / (N - 1)) * W;
        const y = H - ((powers[i] - min) / (max - min)) * H;
        if (i === 0) ctx.moveTo(x, y); else ctx.lineTo(x, y);
    }
    ctx.strokeStyle = hex;
    ctx.lineWidth = 1.5;
    ctx.stroke();

    // Crosshair
    if (crosshairBin >= 0 && crosshairBin < N) {
        const cx = (crosshairBin / (N - 1)) * W;
        const cy = H - ((powers[crosshairBin] - min) / (max - min)) * H;
        ctx.strokeStyle = "rgba(255,255,255,0.4)";
        ctx.lineWidth = 1;
        ctx.setLineDash([4, 4]);
        ctx.beginPath(); ctx.moveTo(cx, 0); ctx.lineTo(cx, H); ctx.stroke();
        ctx.beginPath(); ctx.moveTo(0, cy); ctx.lineTo(W, cy); ctx.stroke();
        ctx.setLineDash([]);

        ctx.beginPath();
        ctx.arc(cx, cy, 3, 0, Math.PI * 2);
        ctx.fillStyle = "#ffffff";
        ctx.fill();
    }

    // Burst-detection high threshold line (absolute = noise_floor + threshold_high_db).
    // Drag to adjust BURST_THRESHOLD_HIGH_DB. Distinct from the IQ-recording
    // trigger, which lives on the time-series chart (different units: per-bin
    // PSD here, broadband mean power there).
    if (triggerLevel != null) {
        const ty = H - ((triggerLevel - min) / (max - min)) * H;
        if (ty >= 0 && ty <= H) {
            ctx.strokeStyle = "rgba(255, 60, 60, 0.7)";
            ctx.lineWidth = 1;
            ctx.setLineDash([6, 4]);
            ctx.beginPath();
            ctx.moveTo(0, ty);
            ctx.lineTo(W, ty);
            ctx.stroke();
            ctx.setLineDash([]);
            ctx.fillStyle = "rgba(255, 60, 60, 0.9)";
            ctx.font = "10px -apple-system, sans-serif";
            ctx.textAlign = "right";
            ctx.fillText("Burst Hi " + triggerLevel.toFixed(1) + " dB/bin", W - 4, ty - 4);
        }
    }

    // Axis labels
    ctx.fillStyle = "rgba(255,255,255,0.5)";
    ctx.font = "10px -apple-system, sans-serif";
    ctx.textAlign = "left";
    const unitLabel = unit || "dBFS";
    ctx.fillText(max.toFixed(0) + " " + unitLabel, 4, 12);
    ctx.fillText(min.toFixed(0) + " " + unitLabel, 4, H - 4);

    if (frequencies.length > 0) {
        const fMin = (frequencies[0] / 1e6).toFixed(1);
        const fMax = (frequencies[frequencies.length - 1] / 1e6).toFixed(1);
        const fMid = (frequencies[Math.floor(frequencies.length / 2)] / 1e6).toFixed(1);
        ctx.textAlign = "left";
        ctx.fillText(fMin + " MHz", 4, H - 14);
        ctx.textAlign = "center";
        ctx.fillText(fMid + " MHz", W / 2, H - 14);
        ctx.textAlign = "right";
        ctx.fillText(fMax + " MHz", W - 4, H - 14);
    }
}

/**
 * Render one row of waterfall pixels into an ImageData at a given row offset.
 * @param {ImageData} imageData
 * @param {number} wfWidth - canvas/image width in pixels
 * @param {number} rowOffset - pixel row (0 = top)
 * @param {number[]} powers - power values per bin
 * @param {number} min - dynamic range minimum
 * @param {number} max - dynamic range maximum
 */
function renderWaterfallRow(imageData, wfWidth, rowOffset, powers, min, max) {
    const N = powers.length;
    const baseIdx = rowOffset * wfWidth * 4;
    for (let x = 0; x < wfWidth; x++) {
        const binIdx = Math.floor((x / wfWidth) * N);
        const val = binIdx < N ? powers[binIdx] : min;
        const [r, g, b] = powerToColor(val, min, max);
        const idx = baseIdx + x * 4;
        imageData.data[idx] = r;
        imageData.data[idx + 1] = g;
        imageData.data[idx + 2] = b;
        imageData.data[idx + 3] = 255;
    }
}

/**
 * Index of the row showing time t (epoch seconds): the row whose
 * [start_epoch, start_epoch + duration_sec) holds t, else the latest row
 * starting before t (a gap), else the first row. -1 when there are no rows.
 * Rows are in start order. Used to keep a selected time when a refresh
 * changes the row grid (raw rows to buckets, or a new bucket size).
 * @param {Array<{start_epoch: number, duration_sec: number}>} stats
 * @param {number} t
 * @returns {number}
 */
function rowAtTime(stats, t) {
    if (!stats || !stats.length) return -1;
    let lo = 0, hi = stats.length - 1, best = -1;
    while (lo <= hi) {
        const mid = (lo + hi) >> 1;
        if (stats[mid].start_epoch <= t) { best = mid; lo = mid + 1; } else { hi = mid - 1; }
    }
    return best < 0 ? 0 : best;
}

// --- Bursts chart (Dashboard): per-model burst counts per time bucket ---

// Fixed colours for the decoders' models; others get a stable colour from a
// hash of the name; unattributed ("") is neutral grey.
const BURST_COLOURS = {
    "RFID-Reader": "#3987e5",
    "SilverSpring-Mesh": "#d95926",
    "SSM": "#199e70",
    "Tone": "#c98500",
    "Cellular-UE": "#8a63d2",
    "": "#6b6f7a",
};
const BURST_PALETTE = ["#d55181", "#2fa7b4", "#9bb53b", "#e07b39", "#5b8def", "#c94f4f", "#4fa36b"];

function burstColour(model) {
    if (Object.prototype.hasOwnProperty.call(BURST_COLOURS, model)) return BURST_COLOURS[model];
    let h = 0;
    for (let i = 0; i < model.length; i++) h = (h * 31 + model.charCodeAt(i)) >>> 0;
    return BURST_PALETTE[h % BURST_PALETTE.length];
}

// Stack each bucket of a /api/detections/counts answer: models in the
// answer's order (largest total first), unattributed ("") on top.
// Returns {buckets: [{t, total, segs: [{model, n, y0, y1}]}], max, models}.
function burstStacks(counts) {
    if (!counts || !Array.isArray(counts.buckets)) return { buckets: [], max: 0, models: [] };
    const models = Array.isArray(counts.models) ? counts.models.slice() : [];
    let max = 0;
    const buckets = counts.buckets.map(function (b) {
        const segs = [];
        let y = 0;
        for (const m of models) {
            const n = (b.models && b.models[m]) || 0;
            if (n > 0) { segs.push({ model: m, n: n, y0: y, y1: y + n }); y += n; }
        }
        const u = b.unattributed || 0;
        if (u > 0) { segs.push({ model: "", n: u, y0: y, y1: y + u }); y += u; }
        if (y > max) max = y;
        return { t: b.t, total: y, segs: segs };
    });
    return { buckets: buckets, max: max, models: models };
}

// How often a live Dashboard refetches its burst counts. The counts cover the
// whole range (they cannot be tailed like the stats), so a 2 s poll refetching
// them would rescan up to millions of rows every time.
var COUNTS_POLL_MS = 30000;

// Whether this load should fetch the counts: always on a full load; on a live
// tail poll only when there are none yet or they are COUNTS_POLL_MS old.
function countsDue(isTail, lastAtMs, nowMs) {
    if (!isTail || lastAtMs == null) return true;
    return nowMs - lastAtMs >= COUNTS_POLL_MS;
}

// What decoded a detection, from its attribution record's source: the
// detectors that write their own rows name themselves; everything else came
// through rtl_433. Used by the Detections pages' detail dialog.
const DECODE_SOURCES = {
    "cell-drx": "Cellular UE (LTE/NR DRX timing)",
    "tone_detector": "Tone detector",
};

function decodeLabel(rec, decoded) {
    if (!decoded) return "rtl_433 ran, nothing decoded";
    const src = rec && typeof rec === "object" ? rec.source : null;
    return (src && DECODE_SOURCES[src]) || "Decoded by rtl_433";
}
