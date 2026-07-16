import sounddevice as sd
from flask import Flask, Response, stream_with_context

app = Flask(__name__)

CHUNK = 1024
RATE = 44100
CHANNELS = 1
device_index = 8  # Укажите правильный индекс микрофона

# Буфер для передачи данных
audio_buffer = []

def audio_callback(indata, frames, time, status):
    # indata - это NumPy массив
    # добавим его в буфер
    audio_buffer.append(indata.copy())

@app.route('/stream')
def stream():
    def generate():
        with sd.InputStream(samplerate=RATE, channels=CHANNELS, device=device_index, callback=audio_callback):
            while True:
                if audio_buffer:
                    data = audio_buffer.pop(0)
                    # преобразуем в байты
                    yield data.tobytes()
    return Response(generate(), mimetype='audio/ogg')

@app.route('/')
def index():
    return '''
    <html>
<head>
    <title>Микрофон в браузере</title>
</head>
<body>
    <h1>Прослушивание микрофона</h1>
    <button id="startBtn">Начать</button>
    <script>
        document.getElementById('startBtn').onclick = async () => {
            try {
                const stream = await navigator.mediaDevices.getUserMedia({ audio: true });
                const audioContext = new AudioContext();
                const source = audioContext.createMediaStreamSource(stream);
                source.connect(audioContext.destination);
            } catch (err) {
                console.error('Ошибка доступа к микрофону:', err);
            }
        };
    </script>
</body>
</html>
    '''

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=8981)