require('dotenv').config();
const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const session = require('express-session');
const { spawn } = require('child_process');
const multer = require('multer');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = parseInt(process.env.PORT || '5900');
const ADMIN_USER = process.env.ADMIN_USER || 'dj';
const ADMIN_PASS = process.env.ADMIN_PASS || 'djpassword';
const SESSION_SECRET = process.env.SESSION_SECRET || crypto.randomBytes(32).toString('hex');

const STREAMS_DIR    = path.join(__dirname, 'streams');
const RADIO_DIR      = path.join(__dirname, 'streams', 'radio');
const TRACKS_DIR     = path.join(__dirname, 'radio-tracks');
const RADIO_STATE_FILE = path.join(__dirname, 'radio-state.json');

for (const d of [STREAMS_DIR, RADIO_DIR, TRACKS_DIR]) fs.mkdirSync(d, { recursive: true });

// ─── Helpers ──────────────────────────────────────────────────────────────────

function getTrackDuration(filepath) {
    return new Promise(resolve => {
        const ff = spawn('ffprobe', [
            '-v', 'quiet', '-print_format', 'json', '-show_format', filepath
        ]);
        let out = '';
        ff.stdout.on('data', d => out += d);
        ff.on('close', () => {
            try { resolve(parseFloat(JSON.parse(out).format.duration) || 0); }
            catch (_) { resolve(0); }
        });
        ff.on('error', () => resolve(0));
    });
}

// ─── Radio state ──────────────────────────────────────────────────────────────

const radio = {
    id: null,
    status: 'stopped',   // 'stopped' | 'playing'
    playlist: [],        // [{id, filename, name, duration}]
    listeners: 0,
    startedAt: null,

    // Один HLS-кодировщик и один декодер текущего трека.
    encoder: null,
    decoder: null,

    currentTrackId: null,
    currentFilename: null,
    currentIndex: -1,
    trackStartedAt: null,

    // Стена времени, соответствующая следующему PCM-сэмплу в HLS.
    // Двигается по фактически переданным байтам, поэтому паузы запуска
    // следующего декодера не накапливают рассинхронизацию метаданных.
    mediaClockMs: null,

    // История нужна браузеру, чтобы сопоставить название с PROGRAM-DATE-TIME HLS.
    trackTimeline: [],

    // Защита от устаревших callback и двойных запусков FFmpeg.
    generation: 0,
    restartTimer: null,
    nextIndexOverride: null,
};

function repairMojibake(value) {
    const text = String(value || '');
    if (!/[ÐÑ]/.test(text)) return text;

    try {
        const repaired = Buffer.from(text, 'latin1').toString('utf8');
        return repaired.includes('\uFFFD') ? text : repaired;
    } catch (_) {
        return text;
    }
}

function saveRadioState() {
    fs.writeFileSync(
        RADIO_STATE_FILE,
        JSON.stringify({
            id: radio.id,
            playlist: radio.playlist,
        }, null, 2),
        'utf8'
    );
}

function loadRadioState() {
    try {
        const d = JSON.parse(fs.readFileSync(RADIO_STATE_FILE, 'utf8'));
        radio.id = d.id || crypto.randomBytes(8).toString('hex');

        let changed = false;

        radio.playlist = (d.playlist || [])
            .filter(track => fs.existsSync(path.join(TRACKS_DIR, track.filename)))
            .map(track => {
                const repairedName = repairMojibake(track.name);
                if (repairedName !== track.name) changed = true;
                return { ...track, name: repairedName };
            });

        if (!d.id || changed || radio.playlist.length !== (d.playlist || []).length) {
            saveRadioState();
        }
    } catch (_) {
        radio.id = crypto.randomBytes(8).toString('hex');
        radio.playlist = [];
        saveRadioState();
    }
}

// Run ffprobe on tracks that don't have duration yet.
async function hydrateDurations() {
    let changed = false;

    for (const track of radio.playlist) {
        if (!track.duration) {
            track.duration = await getTrackDuration(
                path.join(TRACKS_DIR, track.filename)
            );
            changed = true;
        }
    }

    if (changed) saveRadioState();
}

loadRadioState();
hydrateDurations();

function computeCurrentIndex() {
    if (!radio.currentTrackId) return -1;
    return radio.playlist.findIndex(track => track.id === radio.currentTrackId);
}

function clearRadioHls() {
    try {
        for (const filename of fs.readdirSync(RADIO_DIR)) {
            if (
                filename.endsWith('.ts') ||
                filename.endsWith('.tmp') ||
                filename === 'stream.m3u8'
            ) {
                try {
                    fs.unlinkSync(path.join(RADIO_DIR, filename));
                } catch (_) {}
            }
        }
    } catch (_) {}
}

function clearRadioRestartTimer() {
    if (radio.restartTimer) {
        clearTimeout(radio.restartTimer);
        radio.restartTimer = null;
    }
}

function stopProcess(proc, signal = 'SIGTERM') {
    if (!proc) return;

    try {
        proc.kill(signal);
    } catch (_) {}
}

function stopRadioProcesses() {
    clearRadioRestartTimer();

    const decoder = radio.decoder;
    const encoder = radio.encoder;

    radio.decoder = null;
    radio.encoder = null;

    if (decoder) {
        try {
            decoder.stdout.unpipe();
        } catch (_) {}

        stopProcess(decoder);
    }

    if (encoder) {
        try {
            encoder.stdin.end();
        } catch (_) {}

        stopProcess(encoder);
    }
}

function resetCurrentTrack() {
    radio.currentTrackId = null;
    radio.currentFilename = null;
    radio.currentIndex = -1;
    radio.trackStartedAt = null;
    radio.nextIndexOverride = null;
}

function appendTrackTimeline(track, index, startedAt) {
    radio.currentTrackId = track.id;
    radio.currentFilename = track.filename;
    radio.currentIndex = index;
    radio.trackStartedAt = startedAt;

    radio.trackTimeline.push({
        trackId: track.id,
        filename: track.filename,
        name: track.name,
        index,
        startedAt,
    });

    // HLS хранит короткое окно, поэтому 500 событий более чем достаточно.
    if (radio.trackTimeline.length > 500) {
        radio.trackTimeline.splice(0, radio.trackTimeline.length - 500);
    }

    console.log(
        `[radio] Сейчас кодируется: ${track.name} ` +
        `(index=${index}, startedAt=${new Date(startedAt).toISOString()})`
    );
}

function chooseNextTrackIndex(finishedTrackId, previousIndex) {
    if (!radio.playlist.length) return -1;

    if (radio.nextIndexOverride !== null) {
        const forced = Math.max(
            0,
            Math.min(radio.nextIndexOverride, radio.playlist.length - 1)
        );
        radio.nextIndexOverride = null;
        return forced;
    }

    const currentPosition = radio.playlist.findIndex(
        track => track.id === finishedTrackId
    );

    if (currentPosition >= 0) {
        return (currentPosition + 1) % radio.playlist.length;
    }

    // Трек мог быть удалён во время воспроизведения.
    return Math.max(0, Math.min(previousIndex, radio.playlist.length - 1));
}

function scheduleRadioPipelineRestart(reason, oldGeneration) {
    if (
        radio.status !== 'playing' ||
        oldGeneration !== radio.generation ||
        radio.restartTimer
    ) {
        return;
    }

    console.error(`[radio] Перезапуск конвейера: ${reason}`);

    // Инвалидируем callback старых процессов.
    const newGeneration = ++radio.generation;

    stopRadioProcesses();
    clearRadioHls();
    resetCurrentTrack();
    radio.trackTimeline = [];
    radio.mediaClockMs = null;

    radio.restartTimer = setTimeout(() => {
        radio.restartTimer = null;

        if (
            radio.status === 'playing' &&
            newGeneration === radio.generation &&
            radio.playlist.length
        ) {
            startRadioPipeline(newGeneration, 0);
        }
    }, 1000);
}

function startTrackDecoder(generation, requestedIndex) {
    if (
        radio.status !== 'playing' ||
        generation !== radio.generation ||
        !radio.encoder ||
        radio.decoder ||
        !radio.playlist.length
    ) {
        return;
    }

    const index = Math.max(
        0,
        Math.min(requestedIndex, radio.playlist.length - 1)
    );

    const track = radio.playlist[index];
    const filepath = path.join(TRACKS_DIR, track.filename);

    if (!fs.existsSync(filepath)) {
        console.error(`[radio] Файл не найден: ${filepath}`);

        const missingIndex = radio.playlist.findIndex(item => item.id === track.id);
        if (missingIndex >= 0) {
            radio.playlist.splice(missingIndex, 1);
            saveRadioState();
        }

        if (!radio.playlist.length) {
            stopRadioFfmpeg();
            return;
        }

        setTimeout(
            () => startTrackDecoder(
                generation,
                Math.min(index, radio.playlist.length - 1)
            ),
            200
        );
        return;
    }

    /*
     * Каждый файл декодируется отдельно в единый PCM-формат.
     * Благодаря этому MP3/FLAC/WAV/OGG/AAC/M4A можно смешивать в одном радио.
     *
     * Ключевой параметр -re заставляет FFmpeg читать файл в реальном времени,
     * а не прогонять весь плейлист максимально быстро.
     */
    const decoder = spawn('ffmpeg', [
        '-hide_banner',
        '-loglevel', 'warning',
        '-nostdin',

        '-re',
        '-i', filepath,

        '-map', '0:a:0',
        '-vn',
        '-sn',
        '-dn',

        '-af', 'aresample=44100:async=1:first_pts=0',
        '-ac', '2',
        '-ar', '44100',
        '-acodec', 'pcm_s16le',
        '-f', 's16le',
        'pipe:1',
    ], {
        stdio: ['ignore', 'pipe', 'pipe'],
    });

    radio.decoder = decoder;

    let trackAnnounced = false;
    let stderr = '';
    let pcmBytes = 0;

    const announceTrack = () => {
        if (
            trackAnnounced ||
            generation !== radio.generation ||
            radio.status !== 'playing'
        ) {
            return;
        }

        trackAnnounced = true;

        if (!Number.isFinite(radio.mediaClockMs)) {
            radio.mediaClockMs = Date.now();
        }

        appendTrackTimeline(track, index, radio.mediaClockMs);
    };

    decoder.stdout.on('data', chunk => {
        pcmBytes += chunk.length;
        announceTrack();
    });

    /*
     * end:false критичен: окончание одного трека не должно закрывать stdin
     * общего HLS-кодировщика.
     */
    decoder.stdout.pipe(radio.encoder.stdin, { end: false });

    decoder.stderr.on('data', chunk => {
        stderr += chunk.toString();

        if (stderr.length > 12000) {
            stderr = stderr.slice(-12000);
        }
    });

    decoder.on('error', error => {
        console.error(`[radio] Не удалось запустить декодер: ${error.message}`);
    });

    decoder.on('close', (code, signal) => {
        try {
            decoder.stdout.unpipe();
        } catch (_) {}

        if (radio.decoder === decoder) {
            radio.decoder = null;
        }

        if (
            radio.status !== 'playing' ||
            generation !== radio.generation
        ) {
            return;
        }

        if (!trackAnnounced) {
            console.error(
                `[radio] Трек не начал воспроизводиться: ${track.name}; ` +
                `code=${code}, signal=${signal}; ${stderr.trim()}`
            );
        } else if (code !== 0 && signal !== 'SIGTERM') {
            console.error(
                `[radio] Ошибка декодирования ${track.name}; ` +
                `code=${code}, signal=${signal}; ${stderr.trim()}`
            );
        }

        if (trackAnnounced && Number.isFinite(radio.mediaClockMs)) {
            const bytesPerSecond = 44100 * 2 * 2; // sample rate × channels × int16
            radio.mediaClockMs += (pcmBytes / bytesPerSecond) * 1000;
        }

        if (!radio.playlist.length) {
            stopRadioFfmpeg();
            return;
        }

        const nextIndex = chooseNextTrackIndex(track.id, index);

        setTimeout(() => {
            startTrackDecoder(generation, nextIndex);
        }, code === 0 ? 20 : 400);
    });
}

function startRadioPipeline(generation, firstTrackIndex = 0) {
    if (
        radio.status !== 'playing' ||
        generation !== radio.generation ||
        radio.encoder ||
        !radio.playlist.length
    ) {
        return;
    }

    const startNumber = Date.now();

    /*
     * Один постоянный HLS-кодировщик принимает PCM от последовательно
     * запускаемых декодеров треков. Только этот процесс пишет stream.m3u8
     * и seg_*.ts, поэтому конкурирующих FFmpeg больше нет.
     */
    const encoder = spawn('ffmpeg', [
        '-hide_banner',
        '-loglevel', 'warning',
        '-nostdin',

        '-thread_queue_size', '1024',
        '-f', 's16le',
        '-ar', '44100',
        '-ac', '2',
        '-i', 'pipe:0',

        '-c:a', 'aac',
        '-b:a', '192k',

        '-f', 'hls',
        '-hls_time', '2',
        '-hls_list_size', '12',
        '-hls_delete_threshold', '6',
        '-hls_allow_cache', '0',
        '-hls_flags',
        'delete_segments+program_date_time+independent_segments+discont_start+temp_file',

        '-start_number', String(startNumber),
        '-hls_segment_filename',
        path.join(RADIO_DIR, 'seg_%013d.ts'),

        path.join(RADIO_DIR, 'stream.m3u8'),
    ], {
        stdio: ['pipe', 'ignore', 'pipe'],
    });

    radio.encoder = encoder;

    encoder.stdin.on('error', error => {
        // EPIPE будет обработан через close самого кодировщика.
        if (error.code !== 'EPIPE') {
            console.error(`[radio] stdin HLS-кодировщика: ${error.message}`);
        }
    });

    encoder.stderr.on('data', chunk => {
        const text = chunk.toString().trim();
        if (text) {
            console.error(`[radio encoder] ${text}`);
        }
    });

    encoder.on('error', error => {
        console.error(`[radio] Не удалось запустить HLS-кодировщик: ${error.message}`);
    });

    encoder.on('close', (code, signal) => {
        if (radio.encoder === encoder) {
            radio.encoder = null;
        }

        if (
            radio.status === 'playing' &&
            generation === radio.generation
        ) {
            scheduleRadioPipelineRestart(
                `HLS-кодировщик завершился: code=${code}, signal=${signal}`,
                generation
            );
        }
    });

    // stdin уже доступен после spawn(), можно запускать первый декодер.
    startTrackDecoder(generation, firstTrackIndex);
}

function startRadioFfmpeg(firstTrackIndex = 0) {
    if (
        radio.status !== 'playing' ||
        !radio.playlist.length ||
        radio.encoder ||
        radio.decoder
    ) {
        return;
    }

    startRadioPipeline(radio.generation, firstTrackIndex);
}

function stopRadioFfmpeg() {
    radio.status = 'stopped';
    radio.generation++;

    stopRadioProcesses();
    resetCurrentTrack();

    radio.trackTimeline = [];
    radio.mediaClockMs = null;
    radio.startedAt = null;
}

function skipCurrentTrack(nextIndex) {
    if (radio.status !== 'playing' || !radio.decoder) return;

    radio.nextIndexOverride = nextIndex;
    stopProcess(radio.decoder);
}


// ─── Active streams (DJ mode) ─────────────────────────────────────────────────

const activeStreams = new Map();

function stopStream(streamId) {
    const s = activeStreams.get(streamId);
    if (!s) return;
    s.status = 'stopped';
    if (s.ffmpeg) {
        try { s.ffmpeg.stdin.end(); } catch (_) {}
        try { s.ffmpeg.kill('SIGTERM'); } catch (_) {}
    }
    setTimeout(() => {
        fs.rmSync(s.streamDir, { recursive: true, force: true });
        activeStreams.delete(streamId);
    }, 5000);
}

// ─── Express setup ────────────────────────────────────────────────────────────

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server, path: '/ws' });

const trackUpload = multer({
    storage: multer.diskStorage({
        destination: TRACKS_DIR,
        filename: (req, file, cb) => {
            const ext = path.extname(file.originalname).toLowerCase();
            cb(null, crypto.randomBytes(10).toString('hex') + ext);
        },
    }),
    limits: { fileSize: 500 * 1024 * 1024 },
    fileFilter: (req, file, cb) => {
        const ok = /\.(mp3|flac|wav|ogg|aac|m4a)$/i.test(file.originalname);
        cb(null, ok);
    },
});

app.use(express.json());
app.use(express.urlencoded({ extended: true }));
app.use(session({
    secret: SESSION_SECRET,
    resave: false,
    saveUninitialized: false,
    cookie: { maxAge: 86400000, httpOnly: true, sameSite: 'lax' },
}));
app.use('/streams', express.static(STREAMS_DIR, {
    setHeaders: (res, filepath) => {
        if (filepath.endsWith('.m3u8')) {
            res.set({
                'Cache-Control': 'no-store, no-cache, must-revalidate, proxy-revalidate',
                'Pragma': 'no-cache',
                'Expires': '0',
            });
        } else if (filepath.endsWith('.ts')) {
            // Имена сегментов уникальны, короткий cache снижает риск 404 при удалении.
            res.set('Cache-Control', 'public, max-age=60, immutable');
        }
    },
}));
app.use(express.static(path.join(__dirname, 'public')));

function requireAuth(req, res, next) {
    if (req.session.authenticated) return next();
    res.redirect('/');
}

// ─── Auth ─────────────────────────────────────────────────────────────────────

app.get('/', (req, res) => {
    if (req.session.authenticated) return res.redirect('/dashboard');
    res.sendFile(path.join(__dirname, 'public', 'login.html'));
});

app.post('/login', (req, res) => {
    if (req.body.username === ADMIN_USER && req.body.password === ADMIN_PASS) {
        req.session.authenticated = true;
        res.redirect('/dashboard');
    } else {
        res.redirect('/?error=1');
    }
});

app.get('/logout', (req, res) => { req.session.destroy(); res.redirect('/'); });

// ─── Pages ────────────────────────────────────────────────────────────────────

app.get('/dashboard', requireAuth, (req, res) =>
    res.sendFile(path.join(__dirname, 'public', 'dashboard.html')));

app.get('/radio', requireAuth, (req, res) =>
    res.sendFile(path.join(__dirname, 'public', 'radio.html')));

app.get('/watch/:streamId', (req, res) => {
    if (!activeStreams.has(req.params.streamId))
        return res.status(404).sendFile(path.join(__dirname, 'public', 'offline.html'));
    res.sendFile(path.join(__dirname, 'public', 'watch.html'));
});

app.get('/radio/listen/:radioId', (req, res) => {
    if (req.params.radioId !== radio.id)
        return res.status(404).sendFile(path.join(__dirname, 'public', 'offline.html'));
    res.sendFile(path.join(__dirname, 'public', 'radio-listen.html'));
});

// ─── DJ Stream API ────────────────────────────────────────────────────────────

app.get('/api/my-stream', requireAuth, (req, res) => {
    for (const [id, s] of activeStreams) {
        if (s.owner === req.session.id)
            return res.json({ streamId: id, status: s.status, tracklist: s.tracklist });
    }
    res.json({ streamId: null });
});

app.post('/api/stream/start', requireAuth, (req, res) => {
    for (const [id, s] of activeStreams) if (s.owner === req.session.id) stopStream(id);

    const streamId = crypto.randomBytes(10).toString('hex');
    const streamDir = path.join(STREAMS_DIR, streamId);
    fs.mkdirSync(streamDir, { recursive: true });

    activeStreams.set(streamId, {
        owner: req.session.id, status: 'waiting',
        tracklist: Array.isArray(req.body.tracklist) ? req.body.tracklist : [],
        viewers: 0, startedAt: Date.now(), ffmpeg: null, streamDir,
    });
    res.json({ streamId });
});

app.post('/api/stream/:id/tracklist', requireAuth, (req, res) => {
    const s = activeStreams.get(req.params.id);
    if (!s || s.owner !== req.session.id) return res.status(403).json({ error: 'forbidden' });
    s.tracklist = Array.isArray(req.body.tracklist) ? req.body.tracklist : [];
    res.json({ ok: true });
});

app.post('/api/stream/:id/stop', requireAuth, (req, res) => {
    const s = activeStreams.get(req.params.id);
    if (!s || s.owner !== req.session.id) return res.status(403).json({ error: 'forbidden' });
    stopStream(req.params.id);
    res.json({ ok: true });
});

app.get('/api/stream/:id/info', (req, res) => {
    const s = activeStreams.get(req.params.id);
    if (!s || s.status === 'stopped') return res.json({ live: false });
    res.json({ live: s.status === 'live', waiting: s.status === 'waiting',
        viewers: s.viewers, tracklist: s.tracklist, startedAt: s.startedAt });
});

// ─── Radio API ────────────────────────────────────────────────────────────────

app.get('/api/radio/state', requireAuth, (req, res) => {
    res.set('Cache-Control', 'no-store');

    res.json({
        id: radio.id,
        status: radio.status,
        playlist: radio.playlist,
        listeners: radio.listeners,
        startedAt: radio.startedAt,
        currentTrackId: radio.currentTrackId,
        listenUrl: `${req.protocol}://${req.get('host')}/radio/listen/${radio.id}`,
    });
});

app.get('/api/radio/info/:radioId', (req, res) => {
    res.set({
        'Cache-Control': 'no-store, no-cache, must-revalidate, proxy-revalidate',
        'Pragma': 'no-cache',
        'Expires': '0',
        'Surrogate-Control': 'no-store',
    });

    if (req.params.radioId !== radio.id) {
        return res.json({ live: false });
    }

    const currentIndex = computeCurrentIndex();
    const current = currentIndex >= 0
        ? radio.playlist[currentIndex]
        : null;

    res.json({
        live: radio.status === 'playing',
        serverNow: Date.now(),
        startedAt: radio.startedAt,

        currentTrack: current ? current.name : null,
        currentTrackId: current ? current.id : radio.currentTrackId,
        currentIndex,
        trackStartedAt: radio.trackStartedAt,

        total: radio.playlist.length,
        listeners: radio.listeners,

        // Старое поле оставлено для совместимости.
        playlist: radio.playlist.map(track => track.name),

        // Новые поля использует исправленный radio-listen.html.
        playlistItems: radio.playlist.map(track => ({
            id: track.id,
            name: track.name,
        })),
        timeline: radio.trackTimeline.slice(-500),
    });
});

app.post('/api/radio/start', requireAuth, (req, res) => {
    if (!radio.playlist.length) {
        return res.status(400).json({ error: 'Плейлист пуст' });
    }

    if (radio.status === 'playing') {
        return res.json({ ok: true });
    }

    stopRadioProcesses();
    clearRadioHls();
    resetCurrentTrack();

    radio.trackTimeline = [];
    radio.mediaClockMs = null;
    radio.status = 'playing';
    radio.startedAt = Date.now();
    radio.generation++;

    startRadioFfmpeg(0);

    res.json({ ok: true });
});

app.post('/api/radio/stop', requireAuth, (req, res) => {
    stopRadioFfmpeg();
    res.json({ ok: true });
});

app.post('/api/radio/upload', requireAuth, trackUpload.single('file'), async (req, res) => {
    if (!req.file) {
        return res.status(400).json({
            error: 'Файл не загружен или формат не поддерживается',
        });
    }

    const originalBaseName = req.file.originalname.replace(/\.[^/.]+$/, '');
    const name = repairMojibake(originalBaseName);
    const filepath = path.join(TRACKS_DIR, req.file.filename);
    const duration = await getTrackDuration(filepath);

    const track = {
        id: crypto.randomBytes(8).toString('hex'),
        filename: req.file.filename,
        name,
        duration,
    };

    radio.playlist.push(track);
    saveRadioState();

    /*
     * Радио не перезапускаем. Новый трек будет подхвачен на следующем круге.
     * Это исключает обрыв потока при загрузке файла.
     */
    res.json({ ok: true, track });
});

app.delete('/api/radio/track/:trackId', requireAuth, (req, res) => {
    const index = radio.playlist.findIndex(
        track => track.id === req.params.trackId
    );

    if (index === -1) {
        return res.status(404).json({ error: 'not found' });
    }

    const [removed] = radio.playlist.splice(index, 1);
    saveRadioState();

    try {
        fs.unlinkSync(path.join(TRACKS_DIR, removed.filename));
    } catch (_) {}

    if (!radio.playlist.length) {
        stopRadioFfmpeg();
    } else if (
        radio.status === 'playing' &&
        removed.id === radio.currentTrackId
    ) {
        /*
         * Если удалён звучащий трек, переходим на элемент, занявший его место.
         * Остальные изменения плейлиста поток не прерывают.
         */
        skipCurrentTrack(Math.min(index, radio.playlist.length - 1));
    }

    res.json({ ok: true });
});

app.post('/api/radio/reorder', requireAuth, (req, res) => {
    const fromIndex = Number(req.body.fromIndex);
    const toIndex = Number(req.body.toIndex);

    if (
        !Number.isInteger(fromIndex) ||
        !Number.isInteger(toIndex) ||
        fromIndex < 0 ||
        toIndex < 0 ||
        fromIndex >= radio.playlist.length ||
        toIndex >= radio.playlist.length
    ) {
        return res.status(400).json({ error: 'bad params' });
    }

    const [item] = radio.playlist.splice(fromIndex, 1);
    radio.playlist.splice(toIndex, 0, item);
    saveRadioState();

    /*
     * Текущий трек продолжает играть. Новый порядок применяется
     * при выборе следующего трека.
     */
    res.json({ ok: true });
});


// ─── WebSocket ────────────────────────────────────────────────────────────────

wss.on('connection', (ws, req) => {
    const url = new URL(req.url, 'http://localhost');
    const streamId = url.searchParams.get('streamId');
    const role = url.searchParams.get('role');
    const radioId = url.searchParams.get('radioId');

    // Radio listener tracking
    if (radioId) {
        if (radioId !== radio.id) { ws.close(1008, 'Invalid radio'); return; }
        radio.listeners++;
        ws.on('close', () => { if (radio.listeners > 0) radio.listeners--; });
        ws.on('error', () => {});
        return;
    }

    // DJ stream
    const s = activeStreams.get(streamId);
    if (!s) { ws.close(1008, 'No such stream'); return; }

    if (role === 'viewer') {
        s.viewers++;
        ws.on('close', () => { if (s.viewers > 0) s.viewers--; });
        ws.on('error', () => {});
        return;
    }

    if (s.ffmpeg) { ws.close(1008, 'Already broadcasting'); return; }

    const ffmpeg = spawn('ffmpeg', [
        '-loglevel', 'warning',
        '-f', 'matroska', '-i', 'pipe:0',
        '-c:v', 'libx264', '-preset', 'veryfast', '-tune', 'zerolatency',
        '-g', '60', '-sc_threshold', '0',
        '-c:a', 'aac', '-b:a', '128k',
        '-f', 'hls', '-hls_time', '2', '-hls_list_size', '5',
        '-hls_flags', 'delete_segments+append_list',
        '-hls_segment_type', 'mpegts',
        '-hls_segment_filename', path.join(s.streamDir, 'seg%05d.ts'),
        path.join(s.streamDir, 'stream.m3u8'),
    ]);

    ffmpeg.stderr.on('data', d => process.stdout.write(d));
    ffmpeg.on('close', () => { if (s.status === 'live') s.status = 'ended'; });
    s.ffmpeg = ffmpeg;
    s.status = 'live';

    ws.on('message', data => {
        if (ffmpeg.stdin.writable)
            ffmpeg.stdin.write(Buffer.isBuffer(data) ? data : Buffer.from(data));
    });
    ws.on('close', () => { if (s.status === 'live') s.status = 'ended'; try { ffmpeg.stdin.end(); } catch (_) {} });
    ws.on('error', () => { try { ffmpeg.stdin.end(); } catch (_) {} });
});

server.listen(PORT, () => console.log(`DJ Stream server → http://0.0.0.0:${PORT}`));

// Корректно завершаем дочерние FFmpeg при restart/stop Node.js или PM2.
let shuttingDown = false;

function shutdown(signal) {
    if (shuttingDown) return;
    shuttingDown = true;

    console.log(`[server] Получен ${signal}, останавливаем FFmpeg...`);

    stopRadioFfmpeg();

    for (const streamId of [...activeStreams.keys()]) {
        stopStream(streamId);
    }

    server.close(() => process.exit(0));

    setTimeout(() => process.exit(0), 3000).unref();
}

process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));
