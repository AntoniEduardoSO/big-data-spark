from pyspark.sql import SparkSession
from pyspark.sql.functions import col, concat_ws, lit, when, trim, regexp_replace
from pyspark.sql.functions import round, sum, col
import os

print("Iniciando a sessão do Spark...")
spark = SparkSession.builder \
    .appName("Arkhos_ETL_Lote_Completo") \
    .config("spark.sql.parquet.compression.codec", "snappy") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# =======================================================================
# 1. CARREGAMENTO DO DICIONÁRIO E METADADOS
# =======================================================================
caminho_dict = "/opt/spark/data/dicionario.csv"
df_dict = spark.read.option("header", "true").csv(caminho_dict)

df_dict = df_dict.withColumn(
    "tipo_atributo",
    when((col("tipo") == "Num") & (col("tamanho") == "1"), lit("Bool"))
    .otherwise(col("tipo"))
)
df_meta = df_dict.select("variavel", "tipo_atributo")

df_loc = spark.read.option("header", "true").csv("/opt/spark/data/localizacao_escolas.csv") \
    .select(col("id_escola"), col("lat").cast("double"), col("lon").cast("double"))

dict_pandas = df_dict.toPandas()
vars_geral = dict_pandas[dict_pandas['area'] == 'GERAL']['variavel'].tolist()
vars_infra = dict_pandas[dict_pandas['area'] == 'INFRAESTRUTURA']['variavel'].tolist()
vars_matricula = dict_pandas[dict_pandas['area'] == 'MATRICULA']['variavel'].tolist()

# Lista de todas as variáveis esperadas (usada no Join de 2025)
variaveis_esperadas = dict_pandas['variavel'].tolist()

caminho_base_saida = "/opt/spark/data/processed"

# =======================================================================
# 2. LOOP DE PROCESSAMENTO (2017 a 2025)
# =======================================================================
for ano in range(2017, 2026):
    print("\n" + "="*70)
    print(f"🚀 INICIANDO PROCESSAMENTO DO ANO: {ano}")
    print("="*70)

    # --- A. LEITURA DOS ARQUIVOS (Lógica Condicional 2017-2024 vs 2025) ---
    if ano <= 2024:
        arquivo_csv = f"/opt/spark/data/done/microdados_{ano}.csv"
        if not os.path.exists(arquivo_csv):
            print(f"⚠️ Arquivo não encontrado: {arquivo_csv}. Pulando para o próximo ano...")
            continue
            
        print(f"Lendo os microdados legados em: {arquivo_csv}")
        df_base = spark.read.option("header", "true").option("sep", ";").option("encoding", "latin1").csv(arquivo_csv)
    
    else:
        # Lógica para 2025 (Dados Normalizados do INEP)
        arq_escola = f"/opt/spark/data/done/Tabela_Escola_{ano}.csv"
        if not os.path.exists(arq_escola):
            print(f"⚠️ Arquivo base não encontrado: {arq_escola}. Pulando...")
            continue

        print(f"Lendo Tabela_Escola_{ano}.csv e unindo com demais matrizes...")
        df_base = spark.read.option("header", "true").option("sep", ";").option("encoding", "latin1").csv(arq_escola)
        
        # Faz o Left Join distribuído com as outras tabelas caso existam
        outras_tabelas = [f"/opt/spark/data/done/Tabela_Matricula_{ano}.csv", f"/opt/spark/data/done/Tabela_Docente_{ano}.csv"]
        
        for arq_extra in outras_tabelas:
            if os.path.exists(arq_extra):
                print(f"   -> Anexando dados de: {os.path.basename(arq_extra)}")
                df_extra = spark.read.option("header", "true").option("sep", ";").option("encoding", "latin1").csv(arq_extra)
                
                # Seleciona apenas as colunas primárias + as que estão no dicionário e que a df_base ainda não tem
                cols_uteis = [c for c in df_extra.columns if c in variaveis_esperadas and c not in df_base.columns]
                
                if cols_uteis:
                    cols_select = ["NU_ANO_CENSO", "CO_ENTIDADE"] + cols_uteis
                    df_extra_selecionado = df_extra.select(*cols_select)
                    
                    # Merge horizontal (Left Join)
                    df_base = df_base.join(df_extra_selecionado, on=["NU_ANO_CENSO", "CO_ENTIDADE"], how="left")

    # --- B. LIMPEZA GLOBAL (TRIM) ---
    for c in df_base.columns:
        df_base = df_base.withColumn(c, trim(col(c)))

    # Filtro Inicial (Alagoas e Dependência Pública)
    df_filtrado = df_base.filter((col("SG_UF") == "AL") & (col("TP_DEPENDENCIA") < 4))


    # --- C. TABELA 1: SCHOOL INFO (GERAL) ---
    cols_endereco = ['DS_ENDERECO', 'NU_ENDERECO', 'DS_COMPLEMENTO', 'NO_BAIRRO', 'CO_CEP', 'NU_DDD', 'NU_TELEFONE']
    for c in cols_endereco:
        if c in df_filtrado.columns:
            df_filtrado = df_filtrado.withColumn(
                c, 
                when(col(c).isNull(), lit("")).otherwise(regexp_replace(col(c), r'\.0$', ''))
            )

    cols_geral_presentes = [c for c in vars_geral if c in df_filtrado.columns] + ['NU_ANO_CENSO']
    df_info = df_filtrado.select(*cols_geral_presentes)

    if all(c in df_info.columns for c in ['DS_ENDERECO', 'NU_ENDERECO', 'DS_COMPLEMENTO', 'NO_BAIRRO', 'CO_CEP']):
        df_info = df_info.withColumn('endereco', concat_ws(', ', col('DS_ENDERECO'), col('NU_ENDERECO'), col('DS_COMPLEMENTO'), col('NO_BAIRRO'), col('CO_CEP')))

    if all(c in df_info.columns for c in ['NU_DDD', 'NU_TELEFONE']):
        df_info = df_info.withColumn('telefone', concat_ws('', col('NU_DDD'), col('NU_TELEFONE')))

    renames = {
        'NO_ENTIDADE': 'nome_escola', 'CO_ENTIDADE': 'id_escola', 'NO_MUNICIPIO': 'nome_municipio',
        'CO_MUNICIPIO': 'municipio_id', 'NO_MESORREGIAO': 'nome_mesorregiao', 'CO_MESORREGIAO': 'id_mesorregiao',
        'NO_MICRORREGIAO': 'nome_microrregiao', 'CO_MICRORREGIAO': 'id_microrregiao', 'TP_DEPENDENCIA': 'dependencia',
        'TP_LOCALIZACAO': 'localizacao', 'TP_SITUACAO_FUNCIONAMENTO': 'funcionamento', 'CO_ESCOLA_SEDE_VINCULADA': 'sede',
        'IN_LOCAL_FUNC_PREDIO_ESCOLAR': 'alocacao', 'TP_OCUPACAO_PREDIO_ESCOLAR': 'ocupacao', 'NU_ANO_CENSO': 'ano'
    }
    for old, new in renames.items():
        if old in df_info.columns:
            df_info = df_info.withColumnRenamed(old, new)


    # --- D. TABELA 2: INFRAESTRUTURA (MELT + JOIN METADADOS) ---
    cols_infra_presentes = [c for c in vars_infra if c in df_filtrado.columns]
    if cols_infra_presentes:
        df_infra_reduzido = df_filtrado.select('NU_ANO_CENSO', 'CO_ENTIDADE', *cols_infra_presentes)
        df_infra_melted = df_infra_reduzido.unpivot(
            ids=['NU_ANO_CENSO', 'CO_ENTIDADE'], values=cols_infra_presentes, variableColumnName="variavel", valueColumnName="valor"
        )
        df_infra_final = df_infra_melted.join(df_meta, on="variavel", how="left").withColumn("valor", col("valor").cast("int"))
        df_infra_final = df_infra_final.filter(col("valor").isNotNull()) \
            .withColumnRenamed("NU_ANO_CENSO", "ano").withColumnRenamed("CO_ENTIDADE", "id_escola")


    # --- E. TABELA 3: MATRÍCULA (MELT + JOIN METADADOS) ---
    cols_mat_presentes = [c for c in vars_matricula if c in df_filtrado.columns]
    if cols_mat_presentes:
        df_mat_reduzido = df_filtrado.select('NU_ANO_CENSO', 'CO_ENTIDADE', *cols_mat_presentes)
        df_mat_melted = df_mat_reduzido.unpivot(
            ids=['NU_ANO_CENSO', 'CO_ENTIDADE'], values=cols_mat_presentes, variableColumnName="variavel", valueColumnName="valor"
        )
        df_mat_final = df_mat_melted.join(df_meta, on="variavel", how="left").withColumn("valor", col("valor").cast("int"))
        df_mat_final = df_mat_final.filter(col("valor").isNotNull()) \
            .withColumnRenamed("NU_ANO_CENSO", "ano").withColumnRenamed("CO_ENTIDADE", "id_escola")
    
    df_mat_por_escola = df_mat_final.groupBy("id_escola").agg(sum("valor").alias("total_matriculas"))

    df_heatmap_ano = df_mat_por_escola.join(df_loc, on="id_escola", how="inner")


    # --- F. SALVAMENTO EM PARQUET ---
    print(f"Salvando dados de {ano}...")
    
    # Ao invés de usar partitionBy (que pode ser instável em overwrites globais), 
    # gravamos fisicamente na pasta de destino exata da partição
    df_info.write.mode("overwrite").parquet(f"{caminho_base_saida}/school_info/ano={ano}")

    df_heatmap_ano.write.mode("overwrite").parquet(f"{caminho_base_saida}/heatmap_temp/ano={ano}")
    
    if cols_infra_presentes:
        df_infra_final.write.mode("overwrite").parquet(f"{caminho_base_saida}/infrastructure/ano={ano}")
        
    if cols_mat_presentes:
        df_mat_final.write.mode("overwrite").parquet(f"{caminho_base_saida}/enrollment/ano={ano}")
    

    print(f"✅ Ano {ano} concluído!")

print("\n" + "="*70)
print("🎉 TODO O HISTÓRICO (2017-2025) FOI PROCESSADO E SALVO!")
print("="*70)

spark.stop()