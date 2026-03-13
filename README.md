# Capstone-3
CAPSTONE PROJECT 3
Dokumentasi Capstone 3
layanan rental mobil yang berkembang pesat di beberapa kota. Dengan semakin banyaknya pelanggan, kendaraan, dan transaksi rental setiap harinya, perusahaan menghadapi tantangan dalam mengelola data yang tersebar di berbagai sistem operasional. Saat ini, data pelanggan, mobil, dan transaksi tersimpan dalam basis data PostgreSQL di lingkungan on-premise. Data ini sangat berharga untuk analisis bisnis, seperti mengetahui mobil apa yang paling sering di rental, pelanggan setia, atau pendapatan harian. Namun, data tersebut belum terintegrasi dengan baik ke dalam sistem analitik modern, sehingga tim manajemen dan analisis kesulitan mendapatkan laporan yang cepat dan akurat.
Untuk menjawab tantangan tersebut, perusahaan memutuskan untuk membangun Data Pipeline Otomatis yang mampu mengekstrak data dari basis data operasional, mentransformasikan nya, dan membuatnya ke dalam Data Warehouse di Google BigQuery. Dengan demikian, data dapat dianalisis secara lebih efisien dan skenario bisnis seperti tren penyewaan, prediksi pendapatan, atau segmentasi pelanggan dapat dilakukan dengan mudah.
Proyek ini dirancang sebagai implementasi nyata dari materi yang dipelajari di Modul 3, mencakup:
Orkestrasi dengan Apache Airflow untuk menjadwalkan proses insert data simulasi setiap jam ke PostgreSQL, serta proses ingest harian dari PostgreSQL ke BigQuery.
Pemanfaatan Google Cloud Platform (GCP), terutama BigQuery sebagai data warehouse dengan dukungan partisi dan incremental load.
Penerapan konsep Data Warehouse dan Data Modeling melalui pembuatan tabel-tabel yang saling berelasi (customers, cars, rentals) dan dilengkapi kolom created_at untuk keperluan filtering dan partisi.
Penggunaan Docker untuk menjalankan lingkungan Airflow dan PostgreSQL secara terisolasi dan mudah direproduksi.
Integrasi dengan dbt (Data Build Tool) secara opsional untuk transformasi data lebih lanjut (dapat dikembangkan setelah pipeline utama berjalan).
Dengan pipeline ini, diharapkan dapat memiliki fondasi data, memungkinkan analisis real-time dan pengambilan keputusan berbasis data yang lebih akurat. Proyek ini juga menjadi bukti kemampuan seorang data engineer dalam merancang, membangun, dan mengoperasikan pipeline data end-to-end di lingkungan cloud.
Tahap pembuatan project
1 Persiapan lingkungan (install Docker, DBeaver, akun GCP) 
2.Setup Docker Compose untuk PostgreSQL dan Airflow 
3.Membuat tabel di PostgreSQL
4. Membuat koneksi di Airflow
5. Membuat DAG pertama (hourly insert) dan menjalankannya
6. Melihat hasil di DBeaver 
7.Setup koneksi GCP di Airflow (service account) 
8.Membuat DAG kedua (daily ingest ke BigQuery) 
9.Memverifikasi hasil di BigQuery


Masalah yang saya hadapi pada pembuatan:
1. Error: You need to initialize the database. Please run airflow db init.
Masalah: Container Airflow berjalan tetapi database metadata Airflow belum diinisialisasi, sehingga webserver dan scheduler tidak bisa berfungsi.
2. Error: ModuleNotFoundError: No module named 'faker'
Masalah: Library Faker tidak terinstal di dalam container Airflow, sehingga DAG hourly_insert.py gagal di-load (broken DAG).
3 ERROR: You need to initialize the database. Please run `airflow db init`. Make sure the command is run using Airflow version 2.7.3.


Solusi:
Tambahkan service airflow-init di docker-compose.yml
mengInstal module faker langsung di container
Mengupdate airflow ke versi paling baru
