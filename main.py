import sqlite3
import pandas as pd
from pyspark.sql import SparkSession
from pyspark import SparkFiles
import pyspark.sql.functions as func
from pyspark.sql.window import Window

url = '/Users/matheushaliski/Downloads/operacoes_comerciais_inteira1.csv'
url1= '/Users/matheushaliski/Downloads/temperature.csv'
sc= SparkSession.builder.master('local[*]').appName('basics').getOrCreate()
sc.sparkContext.addFile(url)
sc1= SparkSession.builder.master('local[*]').appName('basics').getOrCreate()
sc1.sparkContext.addFile(url1)

df = sc.read.csv(
    "operacoes_comerciais_inteira.csv",
    header=True,
    inferSchema=True,
    sep=";"           
)

df.printSchema()
print(df.columns[:10])

df.createOrReplaceTempView("operacoes_comerciais_inteira1")

#1.Número de transações envolvendo o Brasil através de SQL utilizando o Spark.
res = sc.sql("""
SELECT country_or_area, COUNT(*) AS total_transactions
FROM operacoes_comerciais_inteira1
WHERE country_or_area LIKE 'Brazil%'
GROUP BY country_or_area
""")

res.show(1, False)    
#2.Número de transações envolvendo o Brasil através de dataframes utilizando o
# Spark. (col = coluna)
df.\
filter(func.col("country_or_area")=="Brazil").\
show()

#3.Número de transações envolvendo o Brasil através de dataframe utilizando o\
# Pandas.
df3= pd.read_csv("/Users/matheushaliski/Downloads/operacoes_comerciais_inteira1.csv", sep=";")
df_brasil4 = df3[df3["country_or_area"] == "Brazil"]
num_transacoes4 = len(df_brasil4)
print("Número de transações envolvendo o Brasil:", num_transacoes4)

#4.Número de transações envolvendo o Brazil durante 2016 através de SQL
# utilizando o Spark.
res1 = sc.sql("""
SELECT country_or_area AS Brazil_2016, COUNT(*) AS total_transactions
FROM operacoes_comerciais_inteira1
WHERE country_or_area LIKE 'Brazil%' AND year = 2016
GROUP BY country_or_area
              """)
res1.show(1, False)

#5.Número de transações envolvendo o Brazil durante 2016 através de dataframes
# utilizando o Spark.
res3 = df.\
filter(func.col("country_or_area") == "Brazil").\
filter(func.col("year")==2016).\
show(8)

#6.Número de transações envolvendo o Brazil durante 2016 através de dataframe
# utilizando o Pandas.
res9 = df3[df3["country_or_area"] == "Brazil"]
res9=res9[res9["year"] == 2016]
num_transacoes9 = len(res9)
print("Número de transações envolvendo o Brasil em 2016:", num_transacoes9)

#7.A média da coluna Price para o ano de 2016 no Brazil através de SQL utilizando
# o Spark.
res55 = sc.sql("""
SELECT 
    country_or_area, 
    SUM(trade_usd) AS total_trade_usd, 
    AVG(trade_usd) AS media_trade_usd, 
    COUNT(*) AS total_transactions
FROM operacoes_comerciais_inteira1
WHERE country_or_area = 'Brazil' AND year = 2016
GROUP BY country_or_area
""")
res55.show()


#8. A média da coluna Price para o ano de 2016 no Brazil através de dataframes
# utilizando o Spark.
df.\
select(func.col("country_or_area"),func.col("trade_usd")).\
filter(func.col("country_or_area") == "Brazil").\
filter(func.col("year") == 2016).\
groupBy(func.col("country_or_area")).\
agg(
    func.sum(func.col("trade_usd")).alias("TOTAL_trade_usd"),
    func.avg(func.col("trade_usd")).alias("MEDIA_trade_usd"),
    func.count("*").alias("total_transactions")
).\
show()

#9.A média da coluna Price para o ano de 2016 no Brazil através de dataframe
# utilizando o Pandas.
df3= pd.read_csv("/Users/matheushaliski/Downloads/operacoes_comerciais_inteira1.csv", sep=";")
df_brasil4 = df3[df3["country_or_area"] == "Brazil"]
m9 = df_brasil4[df_brasil4["year"] == 2016]
num_transacoes4 = len(df_brasil4)
total_precotransacoes = m9["trade_usd"].sum()
media_precotransacoes = m9["trade_usd"].mean()
print("Total de trade_usd em 2016:", total_precotransacoes)
print("Média de trade_usd em 2016:", media_precotransacoes) 
print("Número de transações envolvendo o Brasil:", num_transacoes4)

#10.Buscar o preço mínimo por país e por ano, 
# filtrado de forma crescente por ano e país (ordem alfabética) através de SQL utilizando o Spark.
sql01 = sc.sql("""
SELECT 
    country_or_area, 
    year, 
    MIN(trade_usd) AS min_trade_usd
FROM operacoes_comerciais_inteira1
GROUP BY country_or_area, year
ORDER BY year ASC, country_or_area ASC
""")
sql01.show()

#11. Buscar o preço mínimo por país e por ano, filtrado de forma crescente por ano
# e país (ordem alfabética) através de dataframes utilizando o Spark.
print("Questao 11")
df.\
select(func.col("country_or_area"), func.col("year"), func.col("trade_usd")).\
groupBy(func.col("country_or_area"), func.col("year")).\
agg(func.min(func.col("trade_usd")).alias("min_trade_usd")).\
orderBy(func.col("year").asc(), func.col("country_or_area").asc()).\
show()

#12.Buscar o preço mínimo por país e por ano, filtrado de forma crescente por ano
# e país (ordem alfabética) através de dataframe utilizando o Pandas.
print("Questao 12")
df3= pd.read_csv("/Users/matheushaliski/Downloads/operacoes_comerciais_inteira1.csv", sep=";")
min_trade_usd = df3.groupby(["country_or_area", "year"])["trade_usd"].min().reset_index()
min_trade_usd = min_trade_usd.sort_values(by=["year", "country_or_area"])
print(min_trade_usd.head())

#13.Transação que teve o maior preço por kg do tipo export. Buscar essa informação
# e indicar em qual ano, país e categoria, ela aconteceu? Utilize SQL utilizando o Spark
sql = sc.sql(""" 
SELECT 
    country_or_area, 
    year,
    MIN(weight_kg) AS min_weight_kg, 
    MAX(trade_usd) AS max_trade_usd,
    flow
FROM operacoes_comerciais_inteira1
WHERE flow = 'Export' AND weight_kg IS NOT NULL
GROUP BY country_or_area, year, flow
ORDER BY min_weight_kg ASC, max_trade_usd DESC
""")
sql.show()

#14. Transação que teve o maior preço por kg do tipo export. Buscar essa informação
# e indicar em qual ano, país e categoria, ela aconteceu? Utilize dataframes utilizando o Spark.

df.\
  groupBy("country_or_area", "year", "flow").\
  agg(
      func.min("weight_kg").alias("min_weight_kg"),
      func.max("trade_usd").alias("max_trade_usd")
  ).\
  orderBy(func.col("min_weight_kg").asc(), func.col("max_trade_usd").desc()).\
  show()

df1 = sc1.read.csv(
    "temperature.csv",
    header=True,
    inferSchema=True,
    sep=","
)
#15. Crie uma seleção por janela (-2,2) para calcular a média das temperaturas
#médias para a cidade de Washington para o ano de 1999 ordenando por cidade.

df1 = df1.filter((func.col("City") == "Washington") & (func.col("Year") == 1999))
windowSpec = Window.partitionBy("City").orderBy("Year").rowsBetween(-2, 2)
df1.\
printSchema()
df1.createOrReplaceTempView("temperature")
windowSpec = Window.partitionBy("City","Year").rowsBetween(-2, 2)
df_result = df1.withColumn(
    "MovingAvgTemp",
    func.avg("AvgTemperature").over(windowSpec)
)
df_result.select("City", "Year", "Month", "Day", "AvgTemperature", "MovingAvgTemp") \
    .orderBy("City") \
    .show()
windowSpec1 = Window.partitionBy("City").orderBy("Year")
dff2 = df_result.withColumn(
    "MediaMovelTemperatura",
    func.avg("AvgTemperature").over(windowSpec1)
)
dff2.select("City", "Year", "Month", "Day", "AvgTemperature", "MediaMovelTemperatura") \
    .orderBy("City") \
    .show()

#16.Crie uma seleção por janela (-1,1) para calcular a média das temperaturas
#médias para a cidade de Munich para o ano de 1999 ordenando por cidade.

df11 = sc1.read.csv(
    "temperature.csv",
    header=True,
    inferSchema=True,
    sep=","
)
df10 = df11.filter((func.col("City") == "Munich") & (func.col("Year") == 1999))
wspec = Window.partitionBy("City","Year").rowsBetween(-1, 1)
df_munich = df10.withColumn(
    "MediaTemperatura",
    func.avg("AvgTemperature").over(wspec)
)
df_munich.select("City", "Year", "Month", "Day", "AvgTemperature", "MediaTemperatura") \
    .orderBy("City") \
    .show()

#17. Crie uma seleção por janela (-1,1) para calcular a média das temperaturas médias
# para a cidade de Munich para o ano de 1999 ordenando por cidade.

df11 = sc1.read.csv(
    "temperature.csv",
    header=True,
    inferSchema=True,
    sep=","
)
df10 = df11.filter((func.col("City") == "Munich") & (func.col("Year") == 1999))
wspec = Window.partitionBy("City","Year").rowsBetween(-1, 1)
df_munich = df10.withColumn(
    "MediaTemperatura",
    func.avg("AvgTemperature").over(wspec)
)
df_munich.select("City", "Year", "Month", "Day", "AvgTemperature", "MediaTemperatura") \
    .orderBy("City") \
    .show()
#18. Crie uma seleção por janela (-1,1) para encontrar a temperatura máxima e
# mínima para a cidade de Frankfurt para os anos superiores a 2000, ordenando por ano.
df12 = sc1.read.csv(
    "temperature.csv",
    header=True,
    inferSchema=True,
    sep=","
)
df13 = df12.filter((func.col("City") == "Frankfurt") & (func.col("Year") > 2000))
wspec2 = Window.partitionBy("City", "Year").rowsBetween(-1, 1)
df_frankfurt = df13.withColumn(
    "MaxTemperature",
    func.max("AvgTemperature").over(wspec2)
).withColumn(
    "MinTemperature",
    func.min("AvgTemperature").over(wspec2)
)
df_frankfurt.select("City", "Year", "Month", "Day", "AvgTemperature", "MaxTemperature", "MinTemperature") \
    .orderBy("Year") \
    .show()     
#19.Crie uma seleção por janela (-1,1) para encontrar a temperatura máxima e
#mínima para a cidade de Oslo para os anos superiores a 2010, ordenando por ano.
df14 = sc1.read.csv(
    "temperature.csv",
    header=True,
    inferSchema=True,
    sep=","
)
df15 = df14.filter((func.col("City") == "Oslo") & (func.col("Year") > 2010))
wspec3 = Window.partitionBy("City", "Year").rowsBetween(-1, 1)
df_oslo = df15.withColumn(
    "MaxTemperature",
    func.max("AvgTemperature").over(wspec3)
).withColumn(
    "MinTemperature",
    func.min("AvgTemperature").over(wspec3)
)
df_oslo.select("City", "Year", "Month", "Day", "AvgTemperature", "MaxTemperature", "MinTemperature") \
    .orderBy("Year") \
    .show()
#20. Crie uma seleção por janela (0,1) para encontrar a temperatura média por países
# a partir de 2010, ordenado por país.
df16 = sc1.read.csv(
    "temperature.csv",
    header=True,
    inferSchema=True,
    sep=","
)
df17 = df16.filter(func.col("Year") >= 2010)
wspec4 = Window.partitionBy("Country").rowsBetween(0, 1)
df_country_avg = df17.withColumn(
    "AvgCountryTemperature",
    func.avg("AvgTemperature").over(wspec4)
)
df_country_avg.select("Country", "City", "Year", "Month", "Day", "AvgTemperature", "AvgCountryTemperature") \
    .orderBy("Country") \
    .show()
#21. Crie uma seleção por janela (0,1) para encontrar a temperatura média por região
# a partir de 2010, ordenado por região.
df18 = sc1.read.csv(
    "temperature.csv",
    header=True,
    inferSchema=True,
    sep=","
)
df19 = df18.filter(func.col("Year") >= 2010)
wspec5 = Window.partitionBy("Region").rowsBetween(0, 1)
df_region_avg = df19.withColumn(
    "AvgRegionTemperature",
    func.avg("AvgTemperature").over(wspec5)
)
df_region_avg.select("Region", "Country", "City", "Year", "Month", "Day", "AvgTemperature", "AvgRegionTemperature") \
    .orderBy("Region") \
    .show()
#22. Crie uma seleção (-infinito, atual) para encontrar a somatória da temperatura
#média para a cidade de Portland ordenando a janela por cidade e agrupando por ano e
#cidade. Obs: quando usa o groupby junto com janela, é necessário utilizar também a função
#de aggregação (agg), pois primeiro se agrega antes de aplicar a janela.
df1 = sc1.read.csv(
    "temperature.csv",
    header=True,
    inferSchema=True,
    sep=","
)
df1 = df1.filter(func.col("City") == "Portland")

dc1 = df1.\
groupBy("City","Year").\
agg(
    func.avg("AvgTemperature").alias("TotalAvgTemperature")
)
dp1 = ( dc1.withColumn(
     "sum_temp",
     func.sum("TotalAvgTemperature").over(
         Window.partitionBy("City").orderBy("Year").rowsBetween(Window.unboundedPreceding, 0)
     )
 ))
dp1.select("City", "TotalAvgTemperature", "sum_temp").show()
#23. Crie uma seleção (-infinito, atual) para encontrar a somatória da temperatura
#média para a cidade de Munich ordenando a janela por cidade e agrupando por ano e cidade.
#Obs: quando usa-se o groupby junto com janela, é necessário utilizar também a função de
#aggregação (agg), pois primeiro se agrega antes de aplicar a janela.
dq1 = sc1.read.csv(
    "temperature.csv",
    header=True,
    inferSchema=True,
    sep=","
)
dz1 = dq1.filter(func.col("City") == "Munich")

dzz1 = dz1.\
groupBy("City","Year").\
agg(
    func.avg("AvgTemperature").alias("TotalAvgTemperature")
)
daa1 = ( dzz1.withColumn(
     "sum_temp",
     func.sum("TotalAvgTemperature").over(
         Window.partitionBy("City").orderBy("Year").rowsBetween(Window.unboundedPreceding, 0)
     )
 ))
daa1.select("City", "Year", "TotalAvgTemperature", "sum_temp").show()
