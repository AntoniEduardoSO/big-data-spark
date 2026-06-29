from pyspark.sql import SparkSession
from pyspark.sql.functions import col, concat_ws, lit, when, trim, regexp_replace

print("Iniciando a sessão do Spark...")
spark = SparkSession.builder \
    .appName("Arkhos_ETL_Completo") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")


caminho_dict = "/opt/spark/data/dicionario.csv"
df_dict = spark.read.option("header", "true").csv(caminho_dict)


df_dict = df_dict.withColumn(
    "tipo_atributo",
    when((col("tipo") == "Num") & (col("tamanho") == "1"), lit("Bool"))
    .otherwise(col("tipo"))
)


df_meta = df_dict.select("variavel", "tipo_atributo")


dict_pandas = df_dict.toPandas()
vars_geral = dict_pandas[dict_pandas['area'] == 'GERAL']['variavel'].tolist()
vars_infra = dict_pandas[dict_pandas['area'] == 'INFRAESTRUTURA']['variavel'].tolist()
vars_matricula = dict_pandas[dict_pandas['area'] == 'MATRICULA']['variavel'].tolist()


arquivo_csv = "/opt/spark/data/done/microdados_2017.csv"
print(f"Lendo os microdados em: {arquivo_csv}")

df_base = spark.read \
    .option("header", "true") \
    .option("sep", ";") \
    .option("encoding", "latin1") \
    .csv(arquivo_csv)


for c in df_base.columns:
    df_base = df_base.withColumn(c, trim(col(c)))


df_filtrado = df_base.filter((col("SG_UF") == "AL") & (col("TP_DEPENDENCIA") < 4))


print("\n" + "="*60)
print("TABELA 1: SCHOOL INFO (GERAL)")
print("="*60)

cols_endereco = ['DS_ENDERECO', 'NU_ENDERECO', 'DS_COMPLEMENTO', 'NO_BAIRRO', 'CO_CEP', 'NU_DDD', 'NU_TELEFONE']
for c in cols_endereco:
    if c in df_filtrado.columns:
        # Troca nulos por vazio e limpa a notação de erro .0 nos telefones
        df_filtrado = df_filtrado.withColumn(
            c, 
            when(col(c).isNull(), lit(""))\
            .otherwise(regexp_replace(col(c), r'\.0$', ''))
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

df_info.select("ano", "id_escola", "nome_escola", "endereco", "telefone").show(5, truncate=False)



print("\n" + "="*60)
print("TABELA 2: INFRAESTRUTURA (COM TIPAGEM DE DADOS)")
print("="*60)

cols_infra_presentes = [c for c in vars_infra if c in df_filtrado.columns]
df_infra_reduzido = df_filtrado.select('NU_ANO_CENSO', 'CO_ENTIDADE', *cols_infra_presentes)

df_infra_melted = df_infra_reduzido.unpivot(
    ids=['NU_ANO_CENSO', 'CO_ENTIDADE'],
    values=cols_infra_presentes,
    variableColumnName="variavel",
    valueColumnName="valor"
)

#
df_infra_final = df_infra_melted.join(df_meta, on="variavel", how="left")


df_infra_final = df_infra_final.withColumn("valor", col("valor").cast("int"))


df_infra_final = df_infra_final.filter(col("valor").isNotNull()) \
    .withColumnRenamed("NU_ANO_CENSO", "ano") \
    .withColumnRenamed("CO_ENTIDADE", "id_escola")


df_infra_final.select("ano", "id_escola", "variavel", "tipo_atributo", "valor").show(5)


print("\n" + "="*60)
print("TABELA 3: MATRÍCULA (COM TIPAGEM DE DADOS)")
print("="*60)

cols_mat_presentes = [c for c in vars_matricula if c in df_filtrado.columns]
df_mat_reduzido = df_filtrado.select('NU_ANO_CENSO', 'CO_ENTIDADE', *cols_mat_presentes)

df_mat_melted = df_mat_reduzido.unpivot(
    ids=['NU_ANO_CENSO', 'CO_ENTIDADE'],
    values=cols_mat_presentes,
    variableColumnName="variavel",
    valueColumnName="valor"
)


df_mat_final = df_mat_melted.join(df_meta, on="variavel", how="left")


df_mat_final = df_mat_final.withColumn("valor", col("valor").cast("int"))


df_mat_final = df_mat_final.filter(col("valor").isNotNull()) \
    .withColumnRenamed("NU_ANO_CENSO", "ano") \
    .withColumnRenamed("CO_ENTIDADE", "id_escola")

df_mat_final.select("ano", "id_escola", "variavel", "tipo_atributo", "valor").show(5)

# =======================================================================
# PASSO 0: SALVAR OS RESULTADOS EM PARQUET
# =======================================================================
print("\n" + "="*60)
print("SALVANDO DADOS EM PARQUET...")
print("="*60)

caminho_base_saida = "/opt/spark/data/processed"

# 1. Salva Tabela 1: School Info
print("Salvando School Info...")
df_info.write \
    .mode("overwrite") \
    .partitionBy("ano") \
    .parquet(f"{caminho_base_saida}/school_info")

# 2. Salva Tabela 2: Infraestrutura
print("Salvando Infraestrutura...")
df_infra_final.write \
    .mode("overwrite") \
    .partitionBy("ano") \
    .parquet(f"{caminho_base_saida}/infrastructure")

# 3. Salva Tabela 3: Matrícula
print("Salvando Matrícula...")
df_mat_final.write \
    .mode("overwrite") \
    .partitionBy("ano") \
    .parquet(f"{caminho_base_saida}/enrollment")

print("Processamento e salvamento concluídos com sucesso!")

spark.stop()