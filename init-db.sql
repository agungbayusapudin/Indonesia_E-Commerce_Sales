CREATE DATABASE sales_db;

\c sales_db;

CREATE TABLE IF NOT EXISTS sales_orders (
    order_id VARCHAR(50) PRIMARY KEY,
    total_qty INTEGER,
    total_weight_gr INTEGER,
    total_returned_qty INTEGER,
    total_diskon INTEGER,
    product_categories TEXT,
    num_product_categories INTEGER,
    status_pesanan VARCHAR(100),
    alasan_pembatalan TEXT,
    opsi_pengiriman VARCHAR(200),
    metode_pembayaran VARCHAR(100),
    kota_kabupaten VARCHAR(200),
    provinsi VARCHAR(100),
    ongkos_kirim_dibayar_pembeli INTEGER,
    estimasi_potongan_biaya_pengiriman INTEGER,
    total_pembayaran INTEGER,
    perkiraan_ongkos_kirim INTEGER,
    waktu_pesanan_dibuat TIMESTAMP,
    source_file VARCHAR(100),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
