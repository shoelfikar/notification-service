# notification-service

Membaca `payment.events.v1` dan mengirim notifikasi bertanda tangan ke merchant, beserta pengulangannya.

Repository ini adalah bagian dari Payment Orchestration Gateway dan dipasang sebagai submodule di [payment-platform](https://github.com/shoelfikar/payment-platform), yang memuat cara menjalankan seluruh sistem.

> Service ini baru berisi kerangka. Yang sudah ada hanya `GET /healthz` di port 8080.

Nanti terhubung ke: Kafka, dan alamat webhook milik merchant.

`DATABASE_URL` harus menunjuk ke database `payment_notification` dengan user bernama sama. Saat mulai, service menjalankan berkas baru di `migrations/`. Database dan user-nya dibuat oleh `make databases` di payment-platform.

`OTEL_EXPORTER_OTLP_ENDPOINT` adalah alamat penerima trace, misalnya `http://jaeger:4317`. Jika kosong, trace tidak dikirim, tetapi log tetap memuat `trace_id`.

```bash
make test
make lint
make vuln
docker build -t notification-service .
```
