#!/usr/bin/env python3
"""
SCRIPT DE RECONCILIACIÓN ETL
=============================
Compara datos de origen vs Data Warehouse para asegurar
que cuadren al milímetro.
"""

import os
import psycopg2
import pandas as pd
from dotenv import load_dotenv
from datetime import datetime
from tabulate import tabulate

load_dotenv()


def get_oro_connection():
    """Conexión a OroCommerce"""
    return psycopg2.connect(
        host=os.getenv("ORO_DB_HOST"),
        port=int(os.getenv("ORO_DB_PORT")),
        dbname=os.getenv("ORO_DB_NAME"),
        user=os.getenv("ORO_DB_USER"),
        password=os.getenv("ORO_DB_PASS"),
    )


def get_dw_connection():
    """Conexión al Data Warehouse"""
    return psycopg2.connect(
        host=os.getenv("DW_DB_HOST"),
        port=int(os.getenv("DW_DB_PORT")),
        dbname=os.getenv("DW_DB_NAME"),
        user=os.getenv("DW_DB_USER"),
        password=os.getenv("DW_DB_PASS"),
    )


def reconcile_fact_ventas():
    """Reconciliar fact_ventas con origen"""
    print("\n" + "=" * 80)
    print("🔍 RECONCILIACIÓN: FACT_VENTAS")
    print("=" * 80)

    oro_conn = get_oro_connection()
    dw_conn = get_dw_connection()

    # ===== CONTEOS EN ORIGEN =====
    print("\n📊 CONTEOS EN ORIGEN (OroCommerce):")

    # Total órdenes
    q_ordenes = "SELECT COUNT(*) FROM oro_order"
    total_ordenes = pd.read_sql_query(q_ordenes, oro_conn).iloc[0, 0]
    print(f"   oro_order:           {total_ordenes:>10,}")

    # Total line items
    q_items = "SELECT COUNT(*) FROM oro_order_line_item"
    total_items = pd.read_sql_query(q_items, oro_conn).iloc[0, 0]
    print(f"   oro_order_line_item: {total_items:>10,}")

    # Line items VÁLIDOS (los que deben estar en fact_ventas)
    q_validos = """
    SELECT COUNT(DISTINCT oli.id)
    FROM oro_order o
    INNER JOIN oro_order_line_item oli ON o.id = oli.order_id
    WHERE o.created_at IS NOT NULL 
      AND oli.product_id IS NOT NULL
      AND oli.quantity > 0
    """
    line_items_validos = pd.read_sql_query(q_validos, oro_conn).iloc[0, 0]
    print(f"   Line items válidos:  {line_items_validos:>10,}")

    # Órdenes con al menos 1 line item válido
    q_ordenes_validas = """
    SELECT COUNT(DISTINCT o.id)
    FROM oro_order o
    INNER JOIN oro_order_line_item oli ON o.id = oli.order_id
    WHERE o.created_at IS NOT NULL 
      AND oli.product_id IS NOT NULL
      AND oli.quantity > 0
    """
    ordenes_validas = pd.read_sql_query(q_ordenes_validas, oro_conn).iloc[0, 0]
    print(f"   Órdenes válidas:     {ordenes_validas:>10,}")

    # ===== CONTEOS EN DW =====
    print("\n📊 CONTEOS EN DATA WAREHOUSE:")

    try:
        q_dw = "SELECT COUNT(*) FROM fact_ventas"
        total_dw = pd.read_sql_query(q_dw, dw_conn).iloc[0, 0]
        print(f"   fact_ventas:         {total_dw:>10,}")

        q_ordenes_dw = "SELECT COUNT(DISTINCT orden_id) FROM fact_ventas"
        ordenes_dw = pd.read_sql_query(q_ordenes_dw, dw_conn).iloc[0, 0]
        print(f"   Órdenes únicas:      {ordenes_dw:>10,}")

        # Verificar si existe columna orden_id_externo
        try:
            q_ordenes_ext = "SELECT COUNT(DISTINCT orden_id_externo) FROM fact_ventas"
            ordenes_ext_dw = pd.read_sql_query(q_ordenes_ext, dw_conn).iloc[0, 0]
            print(f"   Órdenes externas:    {ordenes_ext_dw:>10,}")
        except:
            ordenes_ext_dw = None
            print(f"   Órdenes externas:    (columna no existe)")

        # Verificar si existe columna line_item_id_externo
        try:
            q_li_ext = "SELECT COUNT(DISTINCT line_item_id_externo) FROM fact_ventas"
            li_ext_dw = pd.read_sql_query(q_li_ext, dw_conn).iloc[0, 0]
            print(f"   Line items externos: {li_ext_dw:>10,}")
        except:
            li_ext_dw = None
            print(f"   Line items externos: (columna no existe)")

    except Exception as e:
        print(f"   ❌ Error consultando DW: {e}")
        total_dw = 0

    # ===== COMPARACIÓN =====
    print("\n📊 COMPARACIÓN:")
    diferencia = total_dw - line_items_validos
    porcentaje = (
        (diferencia / line_items_validos * 100) if line_items_validos > 0 else 0
    )

    print(f"   Origen (line items válidos): {line_items_validos:>10,}")
    print(f"   Destino (fact_ventas):       {total_dw:>10,}")
    print(f"   Diferencia:                  {diferencia:>10,} ({porcentaje:+.2f}%)")

    if diferencia == 0:
        print("\n   ✅ RECONCILIACIÓN EXITOSA: Los datos cuadran al milímetro")
    elif diferencia > 0:
        print(
            f"\n   ⚠️  HAY {diferencia:,} REGISTROS DE MÁS EN DW (posibles duplicados)"
        )
    else:
        print(f"\n   ⚠️  FALTAN {abs(diferencia):,} REGISTROS EN DW")

    # ===== VERIFICAR DUPLICADOS =====
    print("\n🔍 VERIFICACIÓN DE DUPLICADOS:")

    try:
        # Duplicados por orden_id + producto_id
        q_dupes = """
        SELECT orden_id, producto_id, COUNT(*) as cantidad
        FROM fact_ventas
        GROUP BY orden_id, producto_id
        HAVING COUNT(*) > 1
        ORDER BY cantidad DESC
        LIMIT 10
        """
        df_dupes = pd.read_sql_query(q_dupes, dw_conn)

        if len(df_dupes) > 0:
            print(
                f"   ⚠️  Combinaciones (orden_id, producto_id) con duplicados: {len(df_dupes)}"
            )
            print("\n   Top 10 duplicados:")
            print(tabulate(df_dupes, headers="keys", tablefmt="grid", showindex=False))
        else:
            print("   ✅ No hay duplicados por (orden_id, producto_id)")

        # Verificar unicidad de line_item_id_externo si existe
        try:
            q_li_dupes = """
            SELECT line_item_id_externo, COUNT(*) as cantidad
            FROM fact_ventas
            WHERE line_item_id_externo IS NOT NULL
            GROUP BY line_item_id_externo
            HAVING COUNT(*) > 1
            """
            df_li_dupes = pd.read_sql_query(q_li_dupes, dw_conn)

            if len(df_li_dupes) > 0:
                print(
                    f"\n   ❌ ALERTA: {len(df_li_dupes)} line_item_id_externo duplicados!"
                )
            else:
                print("   ✅ Cada line_item_id_externo es único")
        except:
            print("   ℹ️  Columna line_item_id_externo no existe aún")

    except Exception as e:
        print(f"   ❌ Error verificando duplicados: {e}")

    oro_conn.close()
    dw_conn.close()

    return diferencia == 0


def reconcile_dimensions():
    """Reconciliar dimensiones con origen"""
    print("\n" + "=" * 80)
    print("🔍 RECONCILIACIÓN: DIMENSIONES")
    print("=" * 80)

    oro_conn = get_oro_connection()
    dw_conn = get_dw_connection()

    comparisons = []

    # dim_cliente vs oro_customer_user
    try:
        oro_q = "SELECT COUNT(DISTINCT id) FROM oro_customer_user"
        dw_q = "SELECT COUNT(*) FROM dim_cliente WHERE cliente_externo_id IS NOT NULL"
        oro_count = pd.read_sql_query(oro_q, oro_conn).iloc[0, 0]
        dw_count = pd.read_sql_query(dw_q, dw_conn).iloc[0, 0]
        diff = dw_count - oro_count
        status = "✅" if diff >= 0 else "⚠️"
        comparisons.append(
            ["dim_cliente", "oro_customer_user", oro_count, dw_count, diff, status]
        )
    except Exception as e:
        comparisons.append(
            ["dim_cliente", "oro_customer_user", "Error", "Error", 0, f"❌ {e}"]
        )

    # dim_producto vs oro_product
    try:
        oro_q = "SELECT COUNT(*) FROM oro_product"
        dw_q = "SELECT COUNT(*) FROM dim_producto WHERE producto_externo_id IS NOT NULL"
        oro_count = pd.read_sql_query(oro_q, oro_conn).iloc[0, 0]
        dw_count = pd.read_sql_query(dw_q, dw_conn).iloc[0, 0]
        diff = dw_count - oro_count
        status = "✅" if diff >= 0 else "⚠️"
        comparisons.append(
            ["dim_producto", "oro_product", oro_count, dw_count, diff, status]
        )
    except Exception as e:
        comparisons.append(
            ["dim_producto", "oro_product", "Error", "Error", 0, f"❌ {e}"]
        )

    # dim_usuario vs oro_user
    try:
        oro_q = "SELECT COUNT(*) FROM oro_user"
        dw_q = "SELECT COUNT(*) FROM dim_usuario WHERE usuario_externo_id IS NOT NULL"
        oro_count = pd.read_sql_query(oro_q, oro_conn).iloc[0, 0]
        dw_count = pd.read_sql_query(dw_q, dw_conn).iloc[0, 0]
        diff = dw_count - oro_count
        status = "✅" if diff >= 0 else "⚠️"
        comparisons.append(
            ["dim_usuario", "oro_user", oro_count, dw_count, diff, status]
        )
    except Exception as e:
        comparisons.append(["dim_usuario", "oro_user", "Error", "Error", 0, f"❌ {e}"])

    # dim_orden vs oro_order
    try:
        oro_q = "SELECT COUNT(*) FROM oro_order"
        dw_q = "SELECT COUNT(*) FROM dim_orden WHERE orden_externo_id IS NOT NULL"
        oro_count = pd.read_sql_query(oro_q, oro_conn).iloc[0, 0]
        dw_count = pd.read_sql_query(dw_q, dw_conn).iloc[0, 0]
        diff = dw_count - oro_count
        status = "✅" if diff == 0 else "⚠️"
        comparisons.append(
            ["dim_orden", "oro_order", oro_count, dw_count, diff, status]
        )
    except Exception as e:
        comparisons.append(["dim_orden", "oro_order", "Error", "Error", 0, f"❌ {e}"])

    print(
        "\n"
        + tabulate(
            comparisons,
            headers=[
                "Dimensión DW",
                "Tabla Origen",
                "Origen",
                "DW",
                "Diferencia",
                "Estado",
            ],
            tablefmt="grid",
        )
    )

    oro_conn.close()
    dw_conn.close()


def sample_verification():
    """Verificación por muestreo aleatorio"""
    print("\n" + "=" * 80)
    print("🔍 VERIFICACIÓN POR MUESTREO")
    print("=" * 80)

    oro_conn = get_oro_connection()
    dw_conn = get_dw_connection()

    # Obtener 5 órdenes aleatorias del origen que deberían estar en DW
    print("\n📊 Seleccionando 5 órdenes aleatorias del origen...")

    q_sample = """
        SELECT o.id as orden_id, o.identifier, o.created_at::date as fecha,
                     COUNT(oli.id) as total_items,
                     SUM(oli.quantity * oli.value) as total_bruto
        FROM oro_order o
        INNER JOIN oro_order_line_item oli ON o.id = oli.order_id
        WHERE o.created_at IS NOT NULL 
            AND oli.product_id IS NOT NULL
            AND oli.quantity > 0
        GROUP BY o.id, o.identifier, o.created_at
        ORDER BY RANDOM()
        LIMIT 5
        """

    df_sample = pd.read_sql_query(q_sample, oro_conn)

    if len(df_sample) == 0:
        print("   ⚠️  No hay datos en origen para muestrear")
        return

    print(f"\n   Órdenes seleccionadas del ORIGEN:")
    print(tabulate(df_sample, headers="keys", tablefmt="grid", showindex=False))

    # Verificar cada orden en el DW
    print(f"\n📊 Verificando en DW (por orden_id_externo o buscando en dim_orden)...")

    for _, row in df_sample.iterrows():
        orden_id_ext = row["orden_id"]

        # Primero obtener el surrogate key de dim_orden
        try:
            q_dim = f"SELECT orden_id FROM dim_orden WHERE orden_externo_id = {orden_id_ext}"
            df_dim = pd.read_sql_query(q_dim, dw_conn)

            if len(df_dim) > 0:
                orden_sk = df_dim.iloc[0, 0]

                # Buscar en fact_ventas por orden_id (surrogate key)
                q_fact = f"""
                SELECT COUNT(*) as items, SUM(subtotal) as total
                FROM fact_ventas
                WHERE orden_id = {orden_sk}
                """
                df_fact = pd.read_sql_query(q_fact, dw_conn)

                items_dw = df_fact["items"].iloc[0]
                total_dw = df_fact["total"].iloc[0] or 0

                items_origen = row["total_items"]
                total_origen = row["total_bruto"]

                if items_dw == items_origen:
                    print(f"   ✅ Orden {orden_id_ext}: {items_origen} items OK")
                else:
                    print(
                        f"   ⚠️  Orden {orden_id_ext}: origen={items_origen} items, DW={items_dw} items"
                    )
            else:
                print(f"   ❌ Orden {orden_id_ext}: NO existe en dim_orden")

        except Exception as e:
            print(f"   ❌ Error verificando orden {orden_id_ext}: {e}")

    oro_conn.close()
    dw_conn.close()


def add_traceability_columns():
    """Agregar columnas de trazabilidad a fact_ventas si no existen"""
    print("\n" + "=" * 80)
    print("🔧 VERIFICANDO COLUMNAS DE TRAZABILIDAD")
    print("=" * 80)

    dw_conn = get_dw_connection()
    cursor = dw_conn.cursor()

    columns_to_add = [
        ("line_item_id_externo", "BIGINT", "ID original de oro_order_line_item"),
        ("orden_id_externo", "BIGINT", "ID original de oro_order"),
    ]

    for col_name, col_type, description in columns_to_add:
        try:
            # Verificar si existe
            cursor.execute(
                f"""
                SELECT column_name 
                FROM information_schema.columns 
                WHERE table_name = 'fact_ventas' AND column_name = '{col_name}'
            """
            )

            if cursor.fetchone() is None:
                # No existe, agregarla
                cursor.execute(
                    f"ALTER TABLE fact_ventas ADD COLUMN {col_name} {col_type}"
                )
                dw_conn.commit()
                print(f"   ✅ Columna '{col_name}' agregada ({description})")
            else:
                print(f"   ℹ️  Columna '{col_name}' ya existe")

        except Exception as e:
            print(f"   ❌ Error con columna '{col_name}': {e}")
            dw_conn.rollback()

    cursor.close()
    dw_conn.close()


def main():
    """Ejecutar reconciliación completa"""
    print("\n" + "=" * 80)
    print("🚀 RECONCILIACIÓN COMPLETA ETL")
    print(f"⏰ {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("=" * 80)

    try:
        # Agregar columnas de trazabilidad si no existen
        add_traceability_columns()

        # Reconciliar dimensiones
        reconcile_dimensions()

        # Reconciliar fact_ventas
        fact_ok = reconcile_fact_ventas()

        # Verificación por muestreo
        sample_verification()

        print("\n" + "=" * 80)
        if fact_ok:
            print("✅ RECONCILIACIÓN COMPLETADA: Los datos cuadran")
        else:
            print("⚠️  RECONCILIACIÓN COMPLETADA: Hay discrepancias que revisar")
        print("=" * 80 + "\n")

    except Exception as e:
        print(f"\n❌ ERROR: {e}")
        import traceback

        traceback.print_exc()


if __name__ == "__main__":
    main()
