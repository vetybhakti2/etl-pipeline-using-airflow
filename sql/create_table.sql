CREATE TABLE IF NOT EXISTS sales_data (
    id SERIAL PRIMARY KEY,
    tanggal DATE,
    produk VARCHAR(100),
    kategori VARCHAR(50),
    qty INTEGER,
    harga NUMERIC(12, 2),
    total NUMERIC(14, 2),
    loaded_at TIMESTAMP DEFAULT NOW()
);