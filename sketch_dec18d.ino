// Smart Disability Monitoring Bracelet - ESP32 sebagai CLIENT MQTT (broker EMQX)
// Library: PubSubClient (Nick O'Leary), ArduinoJson v7, SparkFun MAX3010x,
//          Adafruit MPU6050 + Adafruit Unified Sensor
//
// Topic (GRUP = "tim11", ID gelang = "gelang01"):
//   kelas-08A/29/tim11/gelang01/cmd      <- ESP32 SUBSCRIBE  ("ON"/"AKTIF" atau "OFF"/"STANDBY")
//   kelas-08A/29/tim11/gelang01/mpu      -> ESP32 PUBLISH   (tiap 2 detik, retained)
//   kelas-08A/29/tim11/gelang01/max      -> ESP32 PUBLISH   (tiap 20 detik, retained)
//   kelas-08A/29/tim11/gelang01/mode     -> ESP32 PUBLISH   ("1" bencana / "0" standby, retained)
//   kelas-08A/29/tim11/gelang01/status   -> ESP32 PUBLISH   ("online"; "offline" lewat LWT)

#include <WiFi.h>
#include <PubSubClient.h>
#include <ArduinoJson.h>
#include <Wire.h>
#include "MAX30105.h"
#include "heartRate.h"
#include <Adafruit_MPU6050.h>
#include <Adafruit_Sensor.h>

// ========================================================
// 1. MULTI-ROUTER WI-FI (hanya 2.4 GHz)
// ========================================================
struct RouterLokasi {
  const char* ssid;
  const char* password;
  const char* namaLokasi;
};

RouterLokasi daftarRouter[] = {
  { "samsung12",       "12345678", "Kelas A" },
   { "saingannya onic", "cirikara", "Kelas B" }
};
const int JUMLAH_ROUTER = sizeof(daftarRouter) / sizeof(daftarRouter[0]);

// ========================================================
// 2. MQTT EMQX & IDENTITAS
// ========================================================
const char* mqttServer = "broker.emqx.io";
const int   mqttPort   = 1883;

const char* GRUP      = "tim11";      // samakan dengan kelompokmu
const char* ID_GELANG = "gelang01";
const char* device_id = "GELANG_01";

char tCmd[80], tMpu[80], tMax[80], tMode[80], tStatus[80];
String clientId;

// ========================================================
// 3. INTERVAL & AMBANG
// ========================================================
const unsigned long INTERVAL_MPU_KIRIM = 2000;
const unsigned long INTERVAL_MAX_KIRIM = 20000;
const unsigned long INTERVAL_RECONNECT = 3000;
const float JATUH_G_MAKS = 2.5;

WiFiClient espClient;
PubSubClient client(espClient);
MAX30105 particleSensor;
Adafruit_MPU6050 mpu;

bool modeBencanaAktif = false;

String lokasiTerkuat = "Tidak Terdeteksi";
long   rssiTerkuat   = -100;

// MAX30102
const byte RATE_SIZE = 4;
byte rates[RATE_SIZE];
byte rateSpot = 0;
byte jumlahDenyut = 0;
long lastBeat = 0;
int beatAvg = 0;
int spo2Est = 0;
long currentIR = 0;
long currentRed = 0;

// MPU6050
float totalAccelG = 1.0;
bool statusJatuh = false;
unsigned long waktuJatuhTerakhir = 0;

unsigned long lastMpuReadTime    = 0;
unsigned long lastMpuPublishTime = 0;
unsigned long lastMaxPublishTime = 0;
unsigned long lastReconnect      = 0;

// ========================================================
// 4. BUAT TOPIC
// ========================================================
void buatTopic() {
  snprintf(tCmd,    sizeof(tCmd),    "kelas-08A/29/%s/%s/cmd",    GRUP, ID_GELANG);
  snprintf(tMpu,    sizeof(tMpu),    "kelas-08A/29/%s/%s/mpu",    GRUP, ID_GELANG);
  snprintf(tMax,    sizeof(tMax),    "kelas-08A/29/%s/%s/max",    GRUP, ID_GELANG);
  snprintf(tMode,   sizeof(tMode),   "kelas-08A/29/%s/%s/mode",   GRUP, ID_GELANG);
  snprintf(tStatus, sizeof(tStatus), "kelas-08A/29/%s/%s/status", GRUP, ID_GELANG);
}

// ========================================================
// 5. SCAN LOKASI & PILIH ROUTER TERKUAT
// ========================================================
void scanDanKonekRouterTerkuat() {
  WiFi.scanDelete();
  int n = WiFi.scanNetworks(false, false, false, 300);
  int indexTerbaik = -1;
  long maxRSSI = -120;

  for (int i = 0; i < n; i++) {
    String scannedSSID = WiFi.SSID(i);
    long scannedRSSI = WiFi.RSSI(i);
    for (int r = 0; r < JUMLAH_ROUTER; r++) {
      if (scannedSSID == daftarRouter[r].ssid && scannedRSSI > maxRSSI) {
        maxRSSI = scannedRSSI;
        indexTerbaik = r;
      }
    }
  }

  if (indexTerbaik != -1) {
    lokasiTerkuat = daftarRouter[indexTerbaik].namaLokasi;
    rssiTerkuat   = maxRSSI;

    if (WiFi.status() != WL_CONNECTED || WiFi.SSID() != daftarRouter[indexTerbaik].ssid) {
      Serial.printf("[WIFI] Beralih ke: %s (%ld dBm)\n", lokasiTerkuat.c_str(), rssiTerkuat);

      client.disconnect();
      WiFi.disconnect(false);
      delay(200);

      WiFi.begin(daftarRouter[indexTerbaik].ssid, daftarRouter[indexTerbaik].password);
      unsigned long start = millis();
      while (WiFi.status() != WL_CONNECTED && millis() - start < 8000) {
        delay(200);
        Serial.print(".");
      }
      Serial.println();
    }
  } else {
    lokasiTerkuat = "Di Luar Jangkauan";
    rssiTerkuat   = -100;
  }
  WiFi.scanDelete();
}

// ========================================================
// 6. MQTT: CALLBACK, PUBLISH MODE, CONNECT
// ========================================================
void publishMode() {
  client.publish(tMode, modeBencanaAktif ? "1" : "0", true);
}

// Dipanggil otomatis setiap ada pesan masuk dari topic yang di-subscribe
void callback(char* topic, byte* payload, unsigned int length) {
  String pesan;
  for (unsigned int i = 0; i < length; i++) pesan += (char)payload[i];
  pesan.trim();
  pesan.toUpperCase();
  Serial.printf("Pesan masuk [%s] = %s\n", topic, pesan.c_str());

  if (strcmp(topic, tCmd) != 0) return;

  if (pesan == "ON" || pesan == "AKTIF" || pesan == "1") {
    modeBencanaAktif = true;
    lastMpuPublishTime = 0;
    lastMaxPublishTime = 0;
    Serial.println(">>> MODE BENCANA AKTIF <<<");
    publishMode();
  } else if (pesan == "OFF" || pesan == "STANDBY" || pesan == "0") {
    modeBencanaAktif = false;
    Serial.println(">>> MODE STANDBY <<<");
    publishMode();
  }
}

void connectMQTT() {
  Serial.print("Menghubungkan ke broker MQTT...");
  // connect(clientId, user, pass, willTopic, willQoS, willRetain, willMessage)
  // LWT: jika gelang putus mendadak, broker otomatis mengumumkan "offline"
  if (client.connect(clientId.c_str(), NULL, NULL, tStatus, 0, true, "offline")) {
    Serial.println("berhasil");
    client.publish(tStatus, "online", true);
    publishMode();
    client.subscribe(tCmd, 1);
  } else {
    Serial.printf("gagal, rc=%d\n", client.state());
  }
}

// Sambung ulang tanpa memblokir program (tiap 3 detik)
void jagaKoneksi() {
  if (client.connected()) return;
  if (millis() - lastReconnect < INTERVAL_RECONNECT && lastReconnect != 0) return;
  lastReconnect = millis();

  if (WiFi.status() != WL_CONNECTED) {
    scanDanKonekRouterTerkuat();
  }
  if (WiFi.status() == WL_CONNECTED) connectMQTT();
}

// ========================================================
// 7. SETUP
// ========================================================
void setup() {
  Serial.begin(115200);
  Wire.begin(21, 22);
  WiFi.mode(WIFI_STA);
  WiFi.setAutoReconnect(false);
  delay(500);

  buatTopic();
  // clientId harus unik; pakai bagian dari MAC address
  clientId = "esp32-gelang-" + String((uint32_t)ESP.getEfuseMac(), HEX);

  if (!particleSensor.begin(Wire, I2C_SPEED_FAST)) {
    Serial.println("[ERROR] MAX30102 tidak terdeteksi!");
    while (1);
  }
  particleSensor.setup();
  particleSensor.setPulseAmplitudeRed(0x1F);
  particleSensor.setPulseAmplitudeIR(0x1F);

  if (!mpu.begin()) {
    Serial.println("[ERROR] MPU6050 tidak terdeteksi!");
    while (1);
  }
  mpu.setAccelerometerRange(MPU6050_RANGE_8_G);
  mpu.setFilterBandwidth(MPU6050_BAND_21_HZ);

  client.setServer(mqttServer, mqttPort);
  client.setCallback(callback);
  client.setBufferSize(512);   // default 256 byte, dinaikkan agar JSON aman

  scanDanKonekRouterTerkuat();
  Serial.println("[READY] Standby menunggu perintah di topic cmd...");
}

// ========================================================
// 8. LOOP UTAMA
// ========================================================
void loop() {
  jagaKoneksi();
  if (client.connected()) client.loop();   // wajib rutin: terima pesan & jaga koneksi

  if (!modeBencanaAktif) {
    delay(20);
    return;
  }

  // --- A. BACA MAX30102 KONTINU ---
  currentIR  = particleSensor.getIR();
  currentRed = particleSensor.getRed();

  if (currentIR > 50000) {
    if (checkForBeat(currentIR) == true) {
      long delta = millis() - lastBeat;
      lastBeat = millis();
      if (delta > 300 && delta < 1700) {
        float bpm = 60.0 / (delta / 1000.0);
        rates[rateSpot++] = (byte)bpm;
        rateSpot %= RATE_SIZE;
        if (jumlahDenyut < RATE_SIZE) jumlahDenyut++;
        int total = 0;
        for (byte x = 0; x < jumlahDenyut; x++) total += rates[x];
        beatAvg = total / jumlahDenyut;
      }
    }
    float ratio = (float)currentRed / (float)currentIR;
    spo2Est = constrain(110 - (int)(17 * ratio), 80, 100);
  } else {
    beatAvg = 0;
    spo2Est = 0;
    jumlahDenyut = 0;
    rateSpot = 0;
  }

  // --- B. BACA MPU6050 TIAP 50 ms ---
  if (millis() - lastMpuReadTime >= 50) {
    lastMpuReadTime = millis();
    sensors_event_t a, g, temp;
    mpu.getEvent(&a, &g, &temp);
    float ax = a.acceleration.x / 9.80665;
    float ay = a.acceleration.y / 9.80665;
    float az = a.acceleration.z / 9.80665;
    totalAccelG = sqrt(ax * ax + ay * ay + az * az);

    if (totalAccelG > JATUH_G_MAKS) {
      statusJatuh = true;
      waktuJatuhTerakhir = millis();
    } else if (statusJatuh && (millis() - waktuJatuhTerakhir > 15000)) {
      statusJatuh = false;
    }
  }

  // --- C. PUBLISH MPU6050 TIAP 2 DETIK ---
  if (millis() - lastMpuPublishTime >= INTERVAL_MPU_KIRIM) {
    lastMpuPublishTime = millis();

    JsonDocument doc;
    doc["device_id"]    = device_id;
    doc["tipe"]         = "mpu";
    doc["akselerasi_g"] = round(totalAccelG * 100) / 100.0;
    doc["jatuh"]        = statusJatuh;
    doc["rssi"]         = WiFi.RSSI();
    doc["lokasi"]       = lokasiTerkuat;

    char buf[256];
    serializeJson(doc, buf);
    Serial.print("[MPU 2D] ");
    Serial.println(buf);

    if (client.connected()) client.publish(tMpu, buf, true);   // retained
  }

  // --- D. PUBLISH MAX30102 + SCAN LOKASI TIAP 20 DETIK ---
  if (millis() - lastMaxPublishTime >= INTERVAL_MAX_KIRIM) {
    lastMaxPublishTime = millis();

    scanDanKonekRouterTerkuat();   // kalau pindah router, koneksi MQTT disambung ulang oleh jagaKoneksi()

    JsonDocument doc;
    doc["device_id"]      = device_id;
    doc["tipe"]           = "max";
    doc["jari_terpasang"] = (currentIR > 50000);
    doc["bpm"]            = beatAvg;
    doc["spo2"]           = spo2Est;
    doc["rssi"]           = rssiTerkuat;
    doc["lokasi"]         = lokasiTerkuat;

    char buf[256];
    serializeJson(doc, buf);
    Serial.print("[MAX 20D] ");
    Serial.println(buf);

    if (client.connected()) client.publish(tMax, buf, true);   // retained
  }
}