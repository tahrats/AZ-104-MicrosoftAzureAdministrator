const express = require('express');
const { spawn } = require('child_process');
const fs = require('fs');
const fsp = require('fs').promises;
const path = require('path');
const os = require('os');

const app = express();
const PORT = 8080;

const ROOT_DIR = __dirname;
const STREAMS_DIR = path.join(ROOT_DIR, 'streams');
const PLAYLISTS_DIR = path.join(ROOT_DIR, 'playlists');

const INACTIVITY_LIMIT = 120_000;
const CLEANUP_INTERVAL = 15_000;

if (!fs.existsSync(STREAMS_DIR)) fs.mkdirSync(STREAMS_DIR, { recursive: true });
if (!fs.existsSync(PLAYLISTS_DIR)) fs.mkdirSync(PLAYLISTS_DIR, { recursive: true });

app.use((req, res, next) => {
    res.setHeader('Access-Control-Allow-Origin', '*');
    res.setHeader('Access-Control-Allow-Headers', 'Origin, X-Requested-With, Content-Type, Accept');
    next();
});

app.use('/hls', express.static(STREAMS_DIR, {
    setHeaders: res => res.set('Cache-Control', 'no-cache')
}));

const active = new Map();
const stats = { startTime: Date.now(), totalStarted: 0, totalStopped: 0, totalErrors: 0, bandwidth: 0 };
const history = [];
const logClients = new Set();

function checkDependencies() {
    const dependencies = ['ffmpeg', 'streamlink'];
    dependencies.forEach(dep => {
        const proc = spawn(dep, ['--version']);
        proc.on('error', () => {
            console.warn(`⚠️ Warning: ${dep} not found in PATH. Streaming will likely fail.`);
        });
    });
}
checkDependencies();

function collectSystemStats() {
    const mem = process.memoryUsage();
    const load = os.loadavg();
    return {
        timestamp: Date.now(),
        uptime: Math.round((Date.now() - stats.startTime) / 1000),
        memory: Math.round(mem.heapUsed / 1024 / 1024),
        cpuCount: os.cpus().length,
        load: load[0],
        active: active.size
    };
}

function broadcastLog(line) {
    const data = `data: ${line.replace(/\n/g,' ')}\n\n`;
    for (const res of logClients) res.write(data);
}

app.get('/logs', (req, res) => {
    res.setHeader('Content-Type', 'text/event-stream');
    res.setHeader('Cache-Control', 'no-cache');
    res.setHeader('Connection', 'keep-alive');
    res.flushHeaders();

    logClients.add(res);

    req.on('close', () => {
        logClients.delete(res);
    });
});

app.get('/playlist.m3u', async (req, res) => {
    try {
        const files = await fsp.readdir(PLAYLISTS_DIR);
        const channels = files
            .filter(f => f.endsWith('.m3u'))
            .map(f => f.replace('.m3u', ''));

        let m3u = '#EXTM3U\n';
        for (const ch of channels) {
            m3u += `#EXTINF:-1, ${ch}\n`;
            m3u += `http://${req.headers.host}/hls/${ch}.m3u8\n`;
        }

        res.setHeader('Content-Type', 'application/x-mpegURL');
        res.send(m3u);
    } catch (e) {
        console.error(e);
        res.status(500).send('Error generating playlist');
    }
});

function parseM3U(file) {
    try {
        const content = fs.readFileSync(file, 'utf-8');
        const line = content.split('\n')
            .map(l => l.trim())
            .find(l => l && !l.startsWith('#'));
        if (!line) throw new Error('No URL found');
        return line;
    } catch (err) {
        throw new Error(`Erreur lecture M3U: ${err.message}`);
    }
}

function getPaths(ch) {
    const dir = path.join(STREAMS_DIR, ch);
    return {
        dir,
        playlist: path.join(dir, `${ch}.m3u8`),
        segments: path.join(dir, `${ch}_%03d.ts`)
    };
}

/**
 * Démarre le flux en utilisant Streamlink comme proxy pour FFmpeg
 */
function startStream(ch, retryCount = 0) {
    if (active.has(ch)) return;

    const m3u = path.join(PLAYLISTS_DIR, `${ch}.m3u`);
    if (!fs.existsSync(m3u)) {
        console.error(`❌ Fichier playlist manquant: ${m3u}`);
        return;
    }

    let url;
    try {
        url = parseM3U(m3u);
    } catch (e) {
        console.error(e.message);
        return;
    }

    const { dir, playlist, segments } = getPaths(ch);
    if (!fs.existsSync(dir)) fs.mkdirSync(dir, { recursive: true });

    // 1. Arguments Streamlink : gère les tokens et le réseau complexe
    const streamlinkArgs = [
        url,
        'best',
        '--stdout',
        '--hls-live-edge', '3',
        '--http-header', 'User-Agent=Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
        '--http-header', 'Referer=https://streamgatos.top/',
        '--loglevel', 'none'
    ];

    // 2. Arguments FFmpeg : reçoit le flux brut via pipe:0 et transmuxe en HLS local
    const useVaapi = process.env.USE_VAAPI === 'true';
    const ffmpegArgs = [
        '-hide_banner', '-loglevel', 'error',
        ...(useVaapi ? [
            '-hwaccel', 'vaapi',
            '-hwaccel_output_format', 'vaapi',
            '-vaapi_device', '/dev/dri/renderD128',
        ] : []),
        '-i', 'pipe:0', // Lit depuis la sortie de Streamlink
        ...(useVaapi ? [
            '-c:v', 'h264_vaapi',
        ] : [
            '-c:v', 'libx264',
            '-preset', 'veryfast',
        ]),
        '-b:v', '4000k',
        '-maxrate', '4000k',
        '-bufsize', '8000k',
        '-force_key_frames', 'expr:gte(t,n_forced*2)',
        '-c:a', 'aac', '-b:a', '128k', '-ac', '2', '-ar', '48000',
        '-f', 'hls',
        '-hls_time', '6',
        '-hls_list_size', '10',
        '-hls_flags', '+independent_segments+delete_segments+temp_file',
        '-hls_segment_type', 'mpegts',
        '-hls_segment_filename', segments,
        playlist
    ];

    const streamlinkProc = spawn('streamlink', streamlinkArgs);
    const ffmpegProc = spawn('ffmpeg', ffmpegArgs);

    // Liaison des processus : Streamlink -> FFmpeg
    streamlinkProc.stdout.pipe(ffmpegProc.stdin);

    const streamState = {
        proc: ffmpegProc,
        slProc: streamlinkProc, // On garde une trace pour le kill
        lastAccess: Date.now(),
        start: Date.now(),
        inputUrl: url,
        intentionalStop: false
    };

    // Gestion des logs
    ffmpegProc.stderr.on('data', d => {
        const line = `[${ch}-FF] ${d.toString().trim()}`;
        broadcastLog(line);
    });

    streamlinkProc.stderr.on('data', d => {
        const line = `[${ch}-SL] ${d.toString().trim()}`;
        broadcastLog(line);
    });

    ffmpegProc.on('exit', async (code, signal) => {
        // Si FFmpeg meurt, on s'assure que Streamlink meurt aussi
        if (streamlinkProc) streamlinkProc.kill('SIGKILL');

        if (streamState.intentionalStop) {
            console.log(`🛑 ${ch} arrêté manuellement.`);
        } else {
            console.log(`⚠️ ${ch} s'est arrêté inopinément (code ${code})`);
        }

        broadcastLog(`🛑 ${ch} stopped`);
        active.delete(ch);
        stats.totalStopped++;

        await safeDeleteFolder(dir);

        if (!streamState.intentionalStop && retryCount < 3) {
            console.log(`🔄 Restart ${ch} (${retryCount + 1}/3)...`);
            setTimeout(() => startStream(ch, retryCount + 1), 5000);
        }
    });

    active.set(ch, streamState);
    stats.totalStarted++;
    console.log(`▶️ ${ch} started via Streamlink proxy`);
    broadcastLog(`▶️ ${ch} started`);
}

async function stopStream(ch) {
    const s = active.get(ch);
    if (!s) return false;

    s.intentionalStop = true;
    if (s.slProc) s.slProc.kill('SIGKILL');
    if (s.proc) s.proc.kill('SIGTERM');

    return true;
}

async function safeDeleteFolder(dir) {
    try {
        await fsp.access(dir);
        await fsp.rm(dir, { recursive: true, force: true });
        console.log(`🗑️ Deleted folder: ${dir}`);
    } catch (e) {
        // Le dossier n'existe pas ou erreur silencieuse
    }
}

// Nettoyage flux inactifs
setInterval(() => {
    const now = Date.now();
    for (const [ch, s] of active) {
        if (now - s.lastAccess > INACTIVITY_LIMIT) {
            console.log(`💤 ${ch} inactif → arrêt`);
            stopStream(ch);
        }
    }
}, CLEANUP_INTERVAL);

// Point d'accès HLS
app.get('/hls/:ch.m3u8', async (req, res) => {
    const ch = req.params.ch;
    if (!/^[\w-]+$/.test(ch)) return res.status(400).send('Invalid channel');
    const { playlist } = getPaths(ch);

    if (!active.has(ch)) {
        startStream(ch);
    } else {
        const s = active.get(ch);
        if (s) s.lastAccess = Date.now();
    }

    res.set('Cache-Control', 'no-cache');

    let waited = 0;
    let clientConnected = true;
    req.on('close', () => { clientConnected = false; });

    while (waited < 15000 && clientConnected) {
        try {
            const st = await fsp.stat(playlist);
            if (st.size > 0) return res.sendFile(playlist);
        } catch (e) {}
        await new Promise(r => setTimeout(r, 1000));
        waited += 1000;
    }

    if (clientConnected) res.status(503).send('Flux pas encore prêt');
});

app.listen(PORT, () => {
    console.log(`🚀 HLS server running on http://localhost:${PORT}`);
});
