import sys
from pyspark.sql import SparkSession

from db_config import ConfigurationError, load_jdbc_config
from input_validation import InputValidationError, validate_csv_input


def main():
    master_csv_path = "/home/hadoop/data/master_jenis_pembayaran.csv"
    try:
        validated_csv = validate_csv_input(
            master_csv_path,
            required_columns=("id_pembayaran", "deskripsi"),
        )
        jdbc_url, jdbc_properties = load_jdbc_config()
    except InputValidationError as exc:
        print(f"Input validation error: {exc}", file=sys.stderr)
        sys.exit(1)
    except ConfigurationError as exc:
        print(f"Configuration error: {exc}", file=sys.stderr)
        sys.exit(1)

    # Inisialisasi SparkSession
    spark = SparkSession.builder \
        .appName("Join PostgreSQL dengan Master CSV") \
        .getOrCreate()

    try:
        # Load main table dari PostgreSQL
        main_table = spark.read.format("jdbc").options(
            url=jdbc_url,
            dbtable="reservasi_wisata_semi",
            **jdbc_properties
        ).load()

        # Load master table dari file CSV
        master_table = spark.read.csv(
            str(validated_csv),
            header=True,
            inferSchema=True
        )

        # Tampilkan schema untuk validasi
        print("Schema Main Table:")
        main_table.printSchema()

        print("Schema Master Table:")
        master_table.printSchema()

        # Rename kolom `deskripsi` di master_table untuk menghindari konflik
        master_table = master_table.withColumnRenamed("deskripsi", "deskripsi_pembayaran")

        # Join kedua tabel menggunakan kolom kunci
        joined_table = main_table.join(master_table, on="id_pembayaran", how="inner")

        # Tampilkan hasil join untuk validasi
        print("Hasil Join:")
        joined_table.show(10)

        # Simpan hasil join ke PostgreSQL
        joined_table.write.format("jdbc").options(
            url=jdbc_url,
            dbtable="reservasi_wisata_final",
            **jdbc_properties
        ).mode("overwrite").save()

        print("Hasil join telah disimpan ke tabel 'reservasi_wisata_final' di PostgreSQL.")
    finally:
        # Menghentikan SparkSession
        spark.stop()


if __name__ == "__main__":
    main()
