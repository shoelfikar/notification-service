# notification-service

Membaca `payment.events.v1` dan mengirim notifikasi bertanda tangan ke merchant, beserta pengulangannya.

Repository ini adalah bagian dari Payment Orchestration Gateway dan dipasang sebagai submodule di [payment-platform](https://github.com/shoelfikar/payment-platform), yang memuat cara menjalankan seluruh sistem.

Yang sudah ada adalah notifikasi `payment.paid`. Notifikasi refund menyusul bersama refund.

## Notifikasi yang diterima merchant

Format dan tanda tangannya mengikuti [Standard Webhooks](https://github.com/standard-webhooks/standard-webhooks/blob/main/spec/standard-webhooks.md), yang punya pustaka untuk banyak bahasa.

```http
POST /notifications
content-type: application/json
webhook-id: 0197a3c2-5b1e-7c40-9d2f-6a1b8e4c7d10.paid
webhook-timestamp: 1798443000
webhook-signature: v1,<tanda tangan dalam base64>

{"type":"payment.paid","timestamp":"2026-12-28T07:30:00Z","data":{"payment_id":"0197a3c2-5b1e-7c40-9d2f-6a1b8e4c7d10","order_reference":"INV-3001","amount_idr":48500}}
```

`timestamp` di isi adalah waktu pembayaran dinyatakan lunas. `webhook-timestamp` adalah waktu pengiriman, dan berubah tiap kali dikirim ulang.

Yang harus dilakukan penerima:

1. **Periksa tanda tangan** pada byte yang diterima, sebelum JSON dibaca. Nilainya adalah HMAC-SHA256 dari `<webhook-id>.<webhook-timestamp>.<isi>`. Kuncinya adalah hasil decode base64 dari bagian setelah `whsec_`.
2. **Tolak `webhook-timestamp` yang lebih dari 5 menit**, supaya kiriman lama tidak bisa dipakai ulang. Pustaka resmi sudah melakukannya.
3. **Simpan `webhook-id`** dalam transaksi yang sama dengan perubahan pesanan. Notifikasi yang sama bisa datang lebih dari sekali dengan ID yang sama.
4. **Jawab 2xx dalam 15 detik.** Jawaban lain, termasuk pengalihan, dihitung gagal.

Kabar lunas bisa datang setelah pembayaran kedaluwarsa. Contoh penerima ada di [cmd/merchant-example](https://github.com/shoelfikar/payment-platform/tree/main/cmd/merchant-example).

## Pengulangan

Kiriman yang gagal diulang setelah 5 detik, 5 menit, 30 menit, 2, 5, 10, 14, 20, dan 24 jam. Tiap jeda ditambah waktu acak sampai 10%, dan `Retry-After` dalam detik diikuti jika lebih lama, paling lama satu hari. Percobaan kesepuluh, sekitar tiga hari setelah yang pertama, adalah yang terakhir. Setelah itu log mencatat error, dan merchant masih bisa membaca status lewat `GET /v1/payments/{id}`.

Notifikasi disimpan di tabel `notifications` sebelum dikirim, jadi merchant yang mati tidak menahan antrean Kafka.

## Konfigurasi

| Variabel | Isi |
|---|---|
| `MERCHANT_ID` | Merchant yang diberi tahu, sama dengan nama di API key |
| `MERCHANT_WEBHOOK_URL` | Alamat penerima. Pakai HTTPS di luar jaringan Docker, karena tanda tangan tidak menyembunyikan isi |
| `MERCHANT_WEBHOOK_SECRET` | `whsec_` dan 24 sampai 64 byte acak dalam base64 |
| `KAFKA_BROKERS` | Alamat Kafka, misalnya `kafka:9092` |

Tiga variabel `MERCHANT_*` diisi semua atau dikosongkan semua. Jika kosong, pembayaran tetap berjalan, tetapi pelunasan tidak diberitahukan dan tidak dikirim setelah alamatnya diisi.

`DATABASE_URL` harus menunjuk ke database `payment_notification` dengan user bernama sama. Saat mulai, service menjalankan berkas baru di `migrations/`. Database dan user-nya dibuat oleh `make databases` di payment-platform.

`OTEL_EXPORTER_OTLP_ENDPOINT` adalah alamat penerima trace, misalnya `http://jaeger:4317`. Jika kosong, trace tidak dikirim, tetapi log tetap memuat `trace_id`.

Uji pengiriman memakai Postgres di container, dan dilewati jika Docker tidak ada.

```bash
make test
make lint
make vuln
docker build -t notification-service .
```
