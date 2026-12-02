"""Dashboard Smart Energy AIoT: menerima data LIVE dari ESP32 (Wokwi) lewat MQTT,
memprosesnya dengan model Decision Tree, lalu menampilkan hasilnya."""
import json
import time
import threading
import collections

import joblib
import pandas as pd
import streamlit as st
import paho.mqtt.client as mqtt

st.set_page_config(page_title="Smart Energy AIoT", page_icon="⚡", layout="wide")

# ---------- CUSTOM UI: Eco-Tech Dashboard ----------
st.markdown("""
<style>
    :root {
        --primary: #FE5F55;
        --peach: #F0B67F;
        --sage: #D6D1B1;
        --mint: #C7EFCF;
        --cream: #EEF5DB;
        --text: #35433B;
        --muted: #748176;
        --white: #FFFFFF;
        --border: #DCE4CF;
    }

    /* Main background */
    .stApp {
        background: var(--cream);
        color: var(--text);
    }

    .main .block-container {
        padding-top: 2rem;
        padding-bottom: 3rem;
        max-width: 1450px;
    }

    [data-testid="stHeader"] {
        background: rgba(238, 245, 219, 0.95);
    }

    /* Sidebar */
    [data-testid="stSidebar"] {
        background: #FFFFFF;
        border-right: 1px solid var(--border);
    }

    [data-testid="stSidebar"] * {
        color: var(--text);
    }

    /* Typography */
    h1 {
        color: var(--text) !important;
        font-size: 2.35rem !important;
        font-weight: 800 !important;
        letter-spacing: -1.2px;
    }

    h2, h3 {
        color: var(--text) !important;
        font-weight: 750 !important;
        letter-spacing: -0.5px;
    }

    p, label, .stMarkdown {
        color: var(--text);
    }

    [data-testid="stCaptionContainer"] {
        color: var(--muted);
    }

    /* Metric cards */
    [data-testid="stMetric"] {
        background: var(--white);
        border: 1px solid var(--border);
        border-radius: 18px;
        padding: 20px;
        box-shadow: 0 5px 18px rgba(53, 67, 59, 0.045);
        transition: transform 0.2s ease, box-shadow 0.2s ease;
    }

    [data-testid="stMetric"]:hover {
        transform: translateY(-3px);
        box-shadow: 0 8px 22px rgba(53, 67, 59, 0.09);
    }

    [data-testid="stMetricLabel"] {
        color: var(--muted) !important;
        font-size: 0.9rem !important;
        font-weight: 500;
    }

    [data-testid="stMetricValue"] {
        color: var(--text) !important;
        font-weight: 800 !important;
    }

    [data-testid="stMetricDelta"] {
        color: #47845E !important;
    }

    /* Tabs */
    [data-testid="stTabs"] [role="tablist"] {
        gap: 10px;
        border-bottom: 1px solid var(--sage);
    }

    [data-testid="stTabs"] button[role="tab"] {
        color: var(--muted);
        padding: 12px 17px;
        border-radius: 10px 10px 0 0;
    }

    [data-testid="stTabs"] button[role="tab"][aria-selected="true"] {
        color: var(--primary) !important;
        border-bottom: 3px solid var(--primary) !important;
        background: rgba(254, 95, 85, 0.06);
        font-weight: 700;
    }

    /* Buttons */
    .stButton > button {
        background: var(--primary);
        color: white !important;
        border: none;
        border-radius: 11px;
        padding: 9px 18px;
        font-weight: 650;
        transition: 0.2s ease;
    }

    .stButton > button:hover {
        background: #E94F46;
        color: white !important;
        box-shadow: 0 4px 12px rgba(254, 95, 85, 0.2);
    }

    /* Selectbox and input */
    [data-baseweb="select"] > div {
        background: white !important;
        border: 1px solid var(--border) !important;
        border-radius: 11px !important;
        color: var(--text) !important;
    }

    [data-baseweb="popover"] {
        background: white !important;
    }

    [data-baseweb="menu"] {
        background: white !important;
    }

    [data-baseweb="menu"] * {
        color: var(--text) !important;
    }

    [data-testid="stTextInput"] input {
        background: white;
        color: var(--text);
        border-radius: 10px;
    }

    /* Radio */
    [data-testid="stRadio"] label {
        color: var(--text) !important;
    }

    /* Alerts */
    [data-testid="stAlert"] {
        background: white !important;
        border: 1px solid var(--border) !important;
        border-left: 5px solid var(--primary) !important;
        border-radius: 13px;
        color: var(--text) !important;
    }

    [data-testid="stAlert"] * {
        color: var(--text) !important;
    }

    /* Expanders */
    [data-testid="stExpander"] {
        background: white;
        border: 1px solid var(--border);
        border-radius: 14px;
        margin-bottom: 10px;
    }

    [data-testid="stExpander"] summary {
        color: var(--text);
        font-weight: 600;
    }

    /* Data tables */
    [data-testid="stDataFrame"],
    [data-testid="stTable"] {
        background: white;
        border: 1px solid var(--border);
        border-radius: 13px;
        overflow: hidden;
    }

    /* File uploader */
    [data-testid="stFileUploader"] section {
        background: white;
        border: 1px dashed var(--sage);
        border-radius: 13px;
    }

    /* Code */
    code {
        color: #D94C43;
        background: #FCE5DF;
        border-radius: 5px;
        padding: 2px 5px;
    }

    hr {
        border-color: var(--border);
    }

    /* Responsive */
    @media (max-width: 768px) {
        .main .block-container {
            padding: 1rem;
        }

        h1 {
            font-size: 1.7rem !important;
        }

        [data-testid="stMetric"] {
            padding: 13px;
        }
    }
</style>
""", unsafe_allow_html=True)



# ---------- PENGATURAN: harus SAMA dengan di kode ESP32 ----------
MQTT_BROKER = "broker.hivemq.com"
MQTT_PORT = 1883
MQTT_TOPIC = "aiot/smartenergy/kel12/data"

FITUR = ["p_lampu", "p_ac", "lux", "suhu", "ada_orang", "kosong_detik"]
KELAS = ["NORMAL", "PERHATIAN", "BOROS_LAMPU", "BOROS_AC", "BOROS_KEDUANYA"]
AKSI = {0: "Tidak ada tindakan", 1: "Peringatan: periksa beban (LED kuning)",
        2: "Relay lampu diputus, LED merah + buzzer", 3: "Relay AC diputus, LED merah + buzzer",
        4: "Relay lampu dan AC diputus, LED merah + buzzer"}
INTERVAL_DETIK = 2  # sama dengan INTERVAL_BACA di ESP32

# Cara dashboard menghubungi broker (ganti kalau jaringan memblokir port 1883)
MODE_KONEKSI = {
    "TCP 1883 (standar)": ("tcp", 1883, False),
    "WebSocket 8000": ("websockets", 8000, False),
    "WebSocket aman 8884": ("websockets", 8884, True),
}


@st.cache_resource
def muat_model():
    return joblib.load("model.joblib")


@st.cache_data
def muat_metrics():
    return json.load(open("metrics.json"))


model, metrics = muat_model(), muat_metrics()


# ---------- Penerima data MQTT (berjalan di latar belakang) ----------
class Buffer:
    def __init__(self):
        self.rows = collections.deque(maxlen=600)
        self.lock = threading.Lock()
        self.connected = False
        self.last_rx = 0.0
        self.error = ""

    def add(self, d):
        d["diterima"] = time.strftime("%H:%M:%S", time.gmtime(time.time() + 7 * 3600))
        with self.lock:
            self.rows.append(d)
            self.last_rx = time.time()

    def df(self):
        with self.lock:
            return pd.DataFrame(list(self.rows))


@st.cache_resource
def mulai_mqtt(mode_name):
    transport, port, aman = MODE_KONEKSI[mode_name]
    buf = Buffer()
    buf.error = "Sedang mencoba terhubung..."

    def on_connect(client, userdata, flags, reason_code, properties=None):
        buf.connected = not reason_code.is_failure
        buf.error = "" if buf.connected else f"Ditolak broker: {reason_code}"
        if buf.connected:
            client.subscribe(MQTT_TOPIC)

    def on_connect_fail(client, userdata):
        buf.connected = False
        buf.error = f"Tidak bisa menjangkau {MQTT_BROKER}:{port} (jaringan atau port diblokir?)"

    def on_disconnect(client, userdata, flags, reason_code, properties=None):
        buf.connected = False
        buf.error = f"Terputus: {reason_code}"

    def on_message(client, userdata, msg):
        try:
            buf.add(json.loads(msg.payload.decode()))
        except Exception:
            pass

    c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, transport=transport)
    if transport == "websockets":
        c.ws_set_options(path="/mqtt")
    if aman:
        c.tls_set()
    c.on_connect, c.on_connect_fail = on_connect, on_connect_fail
    c.on_disconnect, c.on_message = on_disconnect, on_message
    c.reconnect_delay_set(1, 30)
    c.connect_async(MQTT_BROKER, port, 60)
    c.loop_start()
    return buf


# ---------- Pemrosesan AI ----------
def normalisasi(df):
    """Samakan nama kolom (data live maupun CSV Serial Monitor)."""
    df = df.rename(columns={"p_lampu_W": "p_lampu", "p_ac_W": "p_ac", "lux_persen": "lux",
                            "suhu_C": "suhu", "kelembapan": "hum", "timestamp": "ts"}).copy()
    for k in ["cut_lampu", "cut_ac"]:
        df[k] = df[k].astype(int)
    if "relay_lampu" not in df:
        auto = (df["mode"] == "AUTO").astype(int)
        df["relay_lampu"] = 1 - auto * df["cut_lampu"]
        df["relay_ac"] = 1 - auto * df["cut_ac"]
    return df.reset_index(drop=True)


def kelas_esp(r):
    if r["cut_lampu"] and r["cut_ac"]:
        return 4
    if r["cut_lampu"]:
        return 2
    if r["cut_ac"]:
        return 3
    return int(r["status"])


def prediksi(df):
    x = df[FITUR].astype(float).copy()
    x["suhu"] = x["suhu"].clip(15, 40)            # sama seperti pembatasan di ESP32
    x["kosong_detik"] = x["kosong_detik"].clip(upper=300)
    return model.predict(x)


def tampil(df):
    df = normalisasi(df)
    df["kelas_model"] = prediksi(df)
    df["kelas_esp"] = df.apply(kelas_esp, axis=1)
    last = df.iloc[-1]
    k = int(last["kelas_model"])

    (st.success if k == 0 else st.warning if k == 1 else st.error)(
        f"Keputusan AI (model di dashboard): **{KELAS[k]}** — {AKSI[k]}")
    a, b, c, d, e = st.columns(5)
    a.metric("Daya lampu", f"{last['p_lampu']:.0f} W")
    b.metric("Daya AC", f"{last['p_ac']:.0f} W")
    c.metric("Ada orang", "Ya" if last["ada_orang"] else f"Tidak ({int(last['kosong_detik'])} dtk)")
    d.metric("Relay lampu / AC", f"{'ON' if last['relay_lampu'] else 'OFF'} / {'ON' if last['relay_ac'] else 'OFF'}")
    e.metric("Mode", str(last["mode"]))

    cocok = (df["kelas_model"] == df["kelas_esp"]).mean() * 100
    hemat_wh = ((1 - df["relay_lampu"]) * df["p_lampu"] + (1 - df["relay_ac"]) * df["p_ac"]).sum() \
        * INTERVAL_DETIK / 3600
    f, g, h = st.columns(3)
    f.metric("Keputusan ESP32 (di mikrokontroler)", KELAS[int(last["kelas_esp"])])
    g.metric("Kecocokan ESP32 vs dashboard", f"{cocok:.1f}%", help="Model yang sama berjalan di dua tempat")
    h.metric("Estimasi energi dihemat (sesi ini)", f"{hemat_wh:.2f} Wh")

    st.subheader("Daya terhadap waktu")
    st.line_chart(df[["p_lampu", "p_ac"]], y_label="Daya (W)")
    c1, c2 = st.columns(2)
    c1.subheader("Sebaran status")
    c1.bar_chart(df["kelas_model"].map(lambda i: KELAS[i]).value_counts())
    c2.subheader("Riwayat aktivitas")
    ubah = df[(df["relay_lampu"].diff().fillna(0) != 0) | (df["relay_ac"].diff().fillna(0) != 0)
              | (df["mode"] != df["mode"].shift())]
    log = [f"{r.get('ts', '')} | mode {r['mode']} | relay lampu {'ON' if r['relay_lampu'] else 'OFF'}, "
           f"AC {'ON' if r['relay_ac'] else 'OFF'} | {r.get('rekomendasi', '')}" for _, r in ubah.iterrows()]
    c2.text("\n".join(log[-12:][::-1]) or "Belum ada perubahan.")
    with st.expander("Data terbaru"):
        st.dataframe(df.tail(15).iloc[::-1], width="stretch")


@st.fragment(run_every=2)
def live(mode_name):
    buf = mulai_mqtt(mode_name)
    umur = time.time() - buf.last_rx if buf.last_rx else None
    if not buf.connected:
        st.error(f"Belum terhubung ke broker MQTT. {buf.error}\n\nKalau lebih dari 20 detik, ganti \"Koneksi ke broker\" di atas (misalnya WebSocket 8000).")
    elif umur is None or umur > 10:
        st.warning("Terhubung ke broker, tapi belum ada data baru. Pastikan simulasi Wokwi sedang berjalan "
                   f"dan topik sama: `{MQTT_TOPIC}`")
    else:
        st.success(f"Terhubung. Data terakhir {umur:.0f} detik lalu ({len(buf.rows)} data diterima).")
    df = buf.df()
    if not df.empty:
        tampil(df)


# ---------- Tampilan ----------
st.title("⚡ Smart Energy Monitor (AIoT)")
st.caption("Sensor → ESP32 (Wokwi) → MQTT → model AI → keputusan → relay/LED/buzzer → dashboard")
tab1, tab2, tab3 = st.tabs(["📡 Monitoring", "🧪 Evaluasi model", "📘 Latar belakang proyek"])

with tab1:
    sumber = st.radio("Sumber data", ["Live dari Wokwi (MQTT)", "Rekaman CSV (cadangan)"], horizontal=True)
    if sumber.startswith("Live"):
        mode_pilih = st.selectbox("Koneksi ke broker (ganti jika \"Belum terhubung\")", list(MODE_KONEKSI))
        live(mode_pilih)
    else:
        up = st.file_uploader("CSV dari Serial Monitor (dengan baris judul kolom)", type="csv")
        try:
            data = pd.read_csv(up if up else "data_uji.csv", comment="#")
            tampil(data)
        except FileNotFoundError:
            st.info("Unggah file CSV, atau taruh `data_uji.csv` di folder yang sama dengan app.py.")

with tab2:
    st.metric("Akurasi (data uji, label ber-noise)", f"{metrics['accuracy'] * 100:.1f}%",
              f"{metrics['n_train']} latih / {metrics['n_test']} uji")
    st.metric("Kecocokan terhadap aturan tanpa noise", f"{metrics['accuracy_vs_aturan_tanpa_noise'] * 100:.1f}%")
    rep = pd.DataFrame(metrics["report"]).T.loc[KELAS, ["precision", "recall", "f1-score", "support"]]
    st.dataframe(rep.round(3), width="stretch")
    st.write("Confusion matrix (baris = aktual, kolom = prediksi)")
    st.dataframe(pd.DataFrame(metrics["confusion"], index=KELAS, columns=KELAS))
    st.caption("Model: Decision Tree (scikit-learn), dilatih pada data sintetis. Label dibuat dari aturan pakar "
               "dengan 3% noise, jadi angka ini mengukur seberapa baik model meniru aturan, bukan akurasi di dunia nyata.")

with tab3:
    with st.expander("1. Masalah nyata, penerima manfaat, dan mengapa penting"):
        st.markdown("""
**Masalah.** Di rumah, kos, ruang kuliah, dan kantor, lampu dan AC sering dibiarkan menyala padahal
ruangan kosong. Penyebabnya biasanya lupa mematikan atau ruangan dipakai bergantian tanpa ada yang
bertanggung jawab. AC termasuk perangkat dengan daya terbesar, jadi pemborosan ini langsung terasa di
tagihan listrik. Lampu yang menyala terang saat ruangan sudah cukup cahaya juga ikut membuang daya.

**Penerima manfaat.**
- Pengelola gedung atau kampus dan penghuni rumah: tagihan listrik turun.
- Penghuni ruangan: tidak perlu mengingat-ingat mematikan perangkat.
- Lingkungan: konsumsi listrik yang lebih rendah berarti emisi dari pembangkit ikut berkurang.

**Mengapa penting.** Penghematan yang mengandalkan kesadaran manusia sulit konsisten. Sistem ini
memantau kondisi ruangan, memutuskan sendiri apakah perangkat sedang boros, lalu bertindak otomatis.
Kalau ada orang, lampu dan AC tetap menyala. Kalau ruangan kosong, perangkat dimatikan.
""")
    with st.expander("2. Fungsi IoT dan sensor, serta alasan pemilihannya"):
        st.markdown("""
IoT di sini berfungsi membaca kondisi ruangan dan beban listrik secara real-time, lalu mengirimkannya
ke dashboard lewat MQTT. Seluruh rangkaian disimulasikan di **Wokwi** dengan **ESP32** sebagai otaknya
(punya WiFi bawaan dan didukung penuh di Wokwi).

| Komponen | Fungsi | Alasan dipilih |
|---|---|---|
| Sensor PIR | Mendeteksi ada atau tidaknya orang, sekaligus menghitung berapa lama ruangan kosong | Murah, hemat daya, tidak merekam gambar sehingga lebih aman untuk privasi |
| Sensor cahaya (LDR) | Mengukur tingkat cahaya ruangan (lux dalam persen) | Untuk tahu apakah lampu masih perlu menyala |
| DHT22 | Mengukur suhu dan kelembapan ruangan | Untuk menilai apakah pemakaian AC wajar |
| Potensiometer | Mengganti sensor arus untuk mensimulasikan daya lampu dan AC | Wokwi tidak punya sensor arus, jadi nilai daya diatur manual |
| Relay | Memutus atau menyambung lampu dan AC | Mewakili saklar nyata yang dikendalikan ESP32 |
| LED, buzzer, LCD | Memberi tanda status: LED kuning untuk peringatan, LED merah dan buzzer saat boros, LCD untuk info singkat | Penghuni langsung tahu apa yang sedang terjadi |
""")
    with st.expander("3. Cara kerja AI dalam mengolah data IoT"):
        st.markdown(f"""
**Data masuk (6 fitur):** daya lampu, daya AC, tingkat cahaya, suhu, ada atau tidaknya orang, dan lama
ruangan kosong (detik).

**Model:** Decision Tree (scikit-learn) yang mengklasifikasikan kondisi ke dalam 5 kelas:
`NORMAL`, `PERHATIAN`, `BOROS_LAMPU`, `BOROS_AC`, dan `BOROS_KEDUANYA`.

**Alur kerja:**
1. Sensor di Wokwi dibaca oleh ESP32.
2. Model dijalankan **di ESP32** untuk mengambil keputusan: tidak ada tindakan, peringatan (LED kuning),
   atau relay diputus (LED merah dan buzzer).
3. Data dan keputusan dikirim lewat MQTT ke dashboard ini.
4. Dashboard menjalankan **model yang sama** pada data yang masuk, lalu membandingkan hasilnya dengan
   keputusan ESP32 (lihat metrik "Kecocokan ESP32 vs dashboard" di tab Monitoring).

Dengan begitu keputusan tetap berjalan di perangkat walaupun dashboard tidak aktif, sementara dashboard
dipakai untuk memantau, memverifikasi, dan menghitung penghematan.
""")
    with st.expander("4. Keterkaitan dengan SDGs dan targetnya"):
        st.markdown("""
- **SDG 7 (Energi Bersih dan Terjangkau):** target 7.3, meningkatkan efisiensi energi. Sistem
  mengurangi konsumsi listrik yang tidak perlu dari lampu dan AC.
- **SDG 9 (Industri, Inovasi, dan Infrastruktur):** target 9.4, peningkatan efisiensi penggunaan
  sumber daya lewat teknologi. Sistem ini menerapkan IoT dan AI pada infrastruktur gedung.
- **SDG 13 (Penanganan Perubahan Iklim):** listrik yang terpakai lebih sedikit berarti emisi karbon dari
  pembangkit ikut berkurang.
""")
    with st.expander("5. Cara menguji kinerja, akurasi, keberhasilan, dan manfaat"):
        st.markdown(f"""
**Pengujian model.** Model diuji pada data uji terpisah ({metrics['n_train']} data latih dan
{metrics['n_test']} data uji). Hasilnya: akurasi **{metrics['accuracy'] * 100:.1f}%** terhadap label
ber-noise, dan kecocokan **{metrics['accuracy_vs_aturan_tanpa_noise'] * 100:.1f}%** terhadap aturan tanpa
noise. Detail precision, recall, f1-score, dan confusion matrix ada di tab Evaluasi model.

**Pengujian di simulasi Wokwi.** Skenario yang dicoba:
- Ruangan ada orang dan beban wajar: status `NORMAL`, relay tetap ON.
- Ruangan kosong dan lampu menyala: `BOROS_LAMPU`, relay lampu diputus.
- Ruangan kosong dan AC menyala: `BOROS_AC`, relay AC diputus.
- Keduanya boros: `BOROS_KEDUANYA`, relay lampu dan AC diputus.

**Indikator keberhasilan di dashboard:**
- **Kecocokan ESP32 vs dashboard**: makin dekat 100%, makin konsisten model di dua tempat.
- **Estimasi energi dihemat (Wh)**: dihitung dari daya perangkat yang diputus relay dikalikan
  lamanya diputus, selama sesi berjalan.
""")
    with st.expander("6. Keterbatasan, risiko privasi/keamanan, dan pengembangan"):
        st.markdown("""
**Keterbatasan:**
- Model dilatih dengan **data sintetis** yang labelnya dibuat dari aturan pakar. Akurasi tinggi berarti
  model meniru aturan dengan baik, bukan jaminan akurasi di dunia nyata.
- Sensor arus diganti potensiometer, jadi daya adalah nilai simulasi, bukan hasil ukur listrik asli.
- PIR hanya mendeteksi gerakan, sehingga orang yang diam lama bisa dianggap tidak ada.
- Masih berupa simulasi di Wokwi, belum diuji dengan gangguan sensor atau jaringan sungguhan.

**Risiko privasi dan keamanan:**
- Data kehadiran bisa menunjukkan pola aktivitas penghuni, jadi sebaiknya disimpan seminimal mungkin
  dan tidak dikaitkan dengan identitas seseorang.
- PIR tidak merekam gambar atau suara, sehingga lebih aman dari sisi privasi dibanding kamera.
- Saat ini memakai **broker MQTT publik tanpa autentikasi**. Siapa pun yang tahu topiknya bisa membaca
  atau mengirim data palsu. Untuk penggunaan nyata perlu broker pribadi dengan username/password dan TLS.

**Pengembangan:**
- Memakai sensor arus atau daya asli (misalnya PZEM) dan melatih ulang model dengan data nyata.
- Menambah sensor lain (misalnya CO2) agar deteksi kehadiran lebih akurat.
- Menerapkan pada perangkat ESP32 fisik dan memperluas ke banyak ruangan.
- Mengamankan komunikasi MQTT dengan autentikasi dan enkripsi.
""")
    with st.expander("7. Identitas kelompok"):
        st.markdown("""
**Nama kelompok:** 12

| No | Nama | NIM |
|---|---|---|
| 1 | Malik Adhyaksa Santoso | 24051214075 |
| 2 | Eno Tri Febriani | 24051214087 |
| 3 | Ahza Dwi Raharjo | 24051214090 |
| 4 | Diazt Renata | 24051214105 |
| 5 | Narendra Rio Novendi | 24051214160 |
""")

    st.caption("Kelompok 12 · Literasi Digital 189 · Hak cipta © 2026")
