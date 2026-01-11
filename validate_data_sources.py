#!/usr/bin/env python3
"""
SCRIPT DE VALIDACIÓN DE FUENTES DE DATOS
==========================================
Verifica qué datos existen realmente en OroCommerce, OroCRM y CSVs
"""

import psycopg2
import pandas as pd
import os
from pathlib import Path
from datetime import datetime
from dotenv import load_dotenv

load_dotenv()

ROOT = Path(__file__).resolve().parent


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


def validate_oro_orders():
    """Validar datos en oro_order"""
    print("\n" + "=" * 80)
    print("🔍 VALIDANDO ORO_ORDER")
    print("=" * 80)

    conn = get_oro_connection()

    # Total de órdenes
    query = """
    SELECT 
        COUNT(*) as total_ordenes,
        COUNT(DISTINCT customer_id) as clientes_unicos,
        COUNT(DISTINCT user_owner_id) as usuarios_unicos,
        MIN(created_at) as primera_orden,
        MAX(created_at) as ultima_orden,
        COUNT(CASE WHEN created_at IS NULL THEN 1 END) as sin_fecha,
        COUNT(CASE WHEN customer_id IS NULL THEN 1 END) as sin_cliente,
        COUNT(CASE WHEN user_owner_id IS NULL THEN 1 END) as sin_usuario
    FROM oro_order
    """
    df = pd.read_sql_query(query, conn)

    print(f"📊 Total órdenes: {df['total_ordenes'].iloc[0]:,}")
    print(f"👥 Clientes únicos: {df['clientes_unicos'].iloc[0]:,}")
    print(f"👤 Usuarios únicos: {df['usuarios_unicos'].iloc[0]:,}")
    print(f"📅 Primera orden: {df['primera_orden'].iloc[0]}")
    print(f"📅 Última orden: {df['ultima_orden'].iloc[0]}")
    print(f"⚠️  Sin fecha (created_at NULL): {df['sin_fecha'].iloc[0]:,}")
    print(f"⚠️  Sin cliente (customer_id NULL): {df['sin_cliente'].iloc[0]:,}")
    print(f"⚠️  Sin usuario (user_owner_id NULL): {df['sin_usuario'].iloc[0]:,}")

    # Verificar órdenes sin line items
    query_sin_items = """
    SELECT 
        COUNT(DISTINCT o.id) as ordenes_sin_items
    FROM oro_order o
    LEFT JOIN oro_order_line_item oli ON o.id = oli.order_id
    WHERE oli.id IS NULL
    """
    df_sin = pd.read_sql_query(query_sin_items, conn)
    print(f"⚠️  Órdenes SIN line items: {df_sin['ordenes_sin_items'].iloc[0]:,}")

    # Verificar órdenes con line items
    query_con_items = """
    SELECT 
        COUNT(DISTINCT o.id) as ordenes_con_items,
        COUNT(oli.id) as total_line_items
    FROM oro_order o
    JOIN oro_order_line_item oli ON o.id = oli.order_id
    """
    df_con = pd.read_sql_query(query_con_items, conn)
    print(f"✅ Órdenes CON line items: {df_con['ordenes_con_items'].iloc[0]:,}")
    print(f"📦 Total line items: {df_con['total_line_items'].iloc[0]:,}")

    conn.close()
    return df


def validate_oro_line_items():
    """Validar datos en oro_order_line_item"""
    print("\n" + "=" * 80)
    print("🔍 VALIDANDO ORO_ORDER_LINE_ITEM")
    print("=" * 80)

    conn = get_oro_connection()

    query = """
    SELECT 
        COUNT(*) as total_items,
        COUNT(DISTINCT order_id) as ordenes_con_items,
        COUNT(DISTINCT product_id) as productos_unicos,
        COUNT(CASE WHEN product_id IS NULL THEN 1 END) as sin_producto,
        COUNT(CASE WHEN quantity = 0 THEN 1 END) as cantidad_cero,
        COUNT(CASE WHEN quantity < 0 THEN 1 END) as cantidad_negativa,
        COUNT(CASE WHEN quantity > 0 AND product_id IS NOT NULL THEN 1 END) as items_validos,
        SUM(CAST(quantity AS NUMERIC)) as cantidad_total,
        SUM(CAST(quantity * value AS NUMERIC)) as valor_total
    FROM oro_order_line_item
    """
    df = pd.read_sql_query(query, conn)

    print(f"📦 Total line items: {df['total_items'].iloc[0]:,}")
    print(f"🛍️  Órdenes distintas: {df['ordenes_con_items'].iloc[0]:,}")
    print(f"📦 Productos únicos: {df['productos_unicos'].iloc[0]:,}")
    print(f"⚠️  Sin producto: {df['sin_producto'].iloc[0]:,}")
    print(f"⚠️  Cantidad = 0: {df['cantidad_cero'].iloc[0]:,}")
    print(f"⚠️  Cantidad < 0: {df['cantidad_negativa'].iloc[0]:,}")
    print(f"✅ Items VÁLIDOS: {df['items_validos'].iloc[0]:,}")
    print(f"📊 Cantidad total: {df['cantidad_total'].iloc[0]:,.2f}")
    print(f"💰 Valor total: ${df['valor_total'].iloc[0]:,.2f}")

    conn.close()
    return df


def validate_oro_products():
    """Validar productos en OroCommerce"""
    print("\n" + "=" * 80)
    print("🔍 VALIDANDO ORO_PRODUCT")
    print("=" * 80)

    conn = get_oro_connection()

    query = """
    SELECT 
        COUNT(*) as total_productos,
        COUNT(CASE WHEN status = 'enabled' THEN 1 END) as habilitados,
        COUNT(CASE WHEN status = 'disabled' THEN 1 END) as deshabilitados,
        COUNT(DISTINCT organization_id) as organizaciones
    FROM oro_product
    """
    df = pd.read_sql_query(query, conn)

    print(f"📦 Total productos: {df['total_productos'].iloc[0]:,}")
    print(f"✅ Habilitados: {df['habilitados'].iloc[0]:,}")
    print(f"❌ Deshabilitados: {df['deshabilitados'].iloc[0]:,}")
    print(f"🏢 Organizaciones: {df['organizaciones'].iloc[0]:,}")

    conn.close()
    return df


def validate_oro_customers():
    """Validar clientes en OroCommerce"""
    print("\n" + "=" * 80)
    print("🔍 VALIDANDO ORO_CUSTOMER_USER (Clientes)")
    print("=" * 80)

    conn = get_oro_connection()

    # Verificar tabla de clientes
    query = """
    SELECT 
        COUNT(*) as total_clientes,
        COUNT(DISTINCT customer_id) as customer_ids_unicos,
        COUNT(CASE WHEN is_enabled = true THEN 1 END) as habilitados
    FROM oro_customer_user
    """
    df = pd.read_sql_query(query, conn)

    print(f"👥 Total customer_users: {df['total_clientes'].iloc[0]:,}")
    print(f"🏢 Customer IDs únicos: {df['customer_ids_unicos'].iloc[0]:,}")
    print(f"✅ Habilitados: {df['habilitados'].iloc[0]:,}")

    conn.close()
    return df


def validate_oro_users():
    """Validar usuarios en OroCRM"""
    print("\n" + "=" * 80)
    print("🔍 VALIDANDO ORO_USER (Usuarios/Vendedores)")
    print("=" * 80)

    conn = get_oro_connection()

    query = """
    SELECT 
        COUNT(*) as total_usuarios,
        COUNT(CASE WHEN enabled = true THEN 1 END) as habilitados,
        COUNT(DISTINCT organization_id) as organizaciones
    FROM oro_user
    """
    df = pd.read_sql_query(query, conn)

    print(f"👤 Total usuarios: {df['total_usuarios'].iloc[0]:,}")
    print(f"✅ Habilitados: {df['habilitados'].iloc[0]:,}")
    print(f"🏢 Organizaciones: {df['organizaciones'].iloc[0]:,}")

    conn.close()
    return df


def validate_data_warehouse():
    """Validar datos cargados en el DW"""
    print("\n" + "=" * 80)
    print("🔍 VALIDANDO DATA WAREHOUSE")
    print("=" * 80)

    conn = get_dw_connection()

    # Dimensiones
    tables = [
        "dim_fecha",
        "dim_cliente",
        "dim_producto",
        "dim_usuario",
        "dim_orden",
        "dim_almacen",
        "dim_impuestos",
        "dim_promocion",
        "fact_ventas",
        "fact_inventario",
        "fact_transacciones",
    ]

    for table in tables:
        try:
            query = f"SELECT COUNT(*) as total FROM {table}"
            df = pd.read_sql_query(query, conn)
            total = df["total"].iloc[0]
            print(f"📊 {table:25} → {total:>10,} registros")
        except Exception as e:
            print(f"❌ {table:25} → ERROR: {e}")

    # Verificar duplicados en fact_ventas
    print("\n🔍 Validando duplicados en fact_ventas...")
    try:
        query_dupes = """
        SELECT 
            orden_id,
            producto_id,
            COUNT(*) as duplicados
        FROM fact_ventas
        GROUP BY orden_id, producto_id
        HAVING COUNT(*) > 1
        ORDER BY duplicados DESC
        LIMIT 10
        """
        df_dupes = pd.read_sql_query(query_dupes, conn)
        if len(df_dupes) > 0:
            print(f"⚠️  DUPLICADOS ENCONTRADOS: {len(df_dupes)} combinaciones")
            print(df_dupes.to_string())
        else:
            print("✅ No se encontraron duplicados")
    except Exception as e:
        print(f"❌ Error verificando duplicados: {e}")

    conn.close()


def validate_csv_files():
    """Validar archivos CSV de entrada"""
    print("\n" + "=" * 80)
    print("🔍 VALIDANDO ARCHIVOS CSV")
    print("=" * 80)

    csv_dir = ROOT / "data" / "inputs"

    # Buscar todos los CSVs
    if csv_dir.exists():
        csv_files = list(csv_dir.rglob("*.csv"))
        print(f"📁 Directorio: {csv_dir}")
        print(f"📄 Archivos CSV encontrados: {len(csv_files)}")

        for csv_file in csv_files:
            try:
                df = pd.read_csv(csv_file)
                print(f"\n📄 {csv_file.name}")
                print(f"   Registros: {len(df):,}")
                print(f"   Columnas: {', '.join(df.columns.tolist())}")
            except Exception as e:
                print(f"❌ Error leyendo {csv_file.name}: {e}")
    else:
        print(f"⚠️  Directorio {csv_dir} no existe")


def compare_sources_vs_dw():
    """Comparar datos de origen vs DW para detectar discrepancias"""
    print("\n" + "=" * 80)
    print("🔍 COMPARACIÓN ORIGEN vs DATA WAREHOUSE")
    print("=" * 80)

    oro_conn = get_oro_connection()
    dw_conn = get_dw_connection()

    # Comparar órdenes con line items válidos vs fact_ventas
    query_oro = """
    SELECT COUNT(DISTINCT oli.id) as line_items_validos
    FROM oro_order o
    JOIN oro_order_line_item oli ON o.id = oli.order_id
    WHERE o.created_at IS NOT NULL 
      AND oli.product_id IS NOT NULL
      AND oli.quantity > 0
    """
    df_oro = pd.read_sql_query(query_oro, oro_conn)

    query_dw = "SELECT COUNT(*) as registros_dw FROM fact_ventas"
    df_dw = pd.read_sql_query(query_dw, dw_conn)

    origen = df_oro["line_items_validos"].iloc[0]
    destino = df_dw["registros_dw"].iloc[0]
    diferencia = destino - origen
    porcentaje = (diferencia / origen * 100) if origen > 0 else 0

    print(f"\n📊 FACT_VENTAS:")
    print(f"   Origen (line_items válidos):  {origen:>10,}")
    print(f"   Destino (fact_ventas):        {destino:>10,}")
    print(f"   Diferencia:                   {diferencia:>10,} ({porcentaje:+.2f}%)")

    if abs(diferencia) > 0:
        print(f"   ⚠️  DISCREPANCIA DETECTADA")
    else:
        print(f"   ✅ Datos coinciden")

    oro_conn.close()
    dw_conn.close()


def main():
    """Ejecutar todas las validaciones"""
    print("\n" + "=" * 80)
    print("🚀 VALIDACIÓN COMPLETA DE FUENTES DE DATOS")
    print(f"⏰ {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("=" * 80)

    try:
        # Validar OroCommerce
        validate_oro_orders()
        validate_oro_line_items()
        validate_oro_products()
        validate_oro_customers()
        validate_oro_users()

        # Validar CSVs
        validate_csv_files()

        # Validar Data Warehouse
        validate_data_warehouse()

        # Comparar origen vs destino
        compare_sources_vs_dw()

        print("\n" + "=" * 80)
        print("✅ VALIDACIÓN COMPLETADA")
        print("=" * 80 + "\n")

    except Exception as e:
        print(f"\n❌ ERROR: {e}")
        import traceback

        traceback.print_exc()


if __name__ == "__main__":
    main()
