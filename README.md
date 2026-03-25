# notification-service

Membaca `payment.events.v1` dan mengirim notifikasi bertanda tangan ke merchant, beserta pengulangannya.

Repository ini adalah bagian dari Payment Orchestration Gateway dan dipasang sebagai submodule di [payment-platform](https://github.com/shoelfikar/payment-platform), yang memuat cara menjalankan seluruh sistem.

> Service ini baru berisi kerangka. Yang sudah ada hanya `GET /healthz` di port 8080.

Nanti terhubung ke: Kafka, dan alamat webhook milik merchant.

```bash
make test
make lint
make vuln
docker build -t notification-service .
```
