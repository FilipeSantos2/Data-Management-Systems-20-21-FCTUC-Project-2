# Data Management Systems 20/21 (FCTUC) - Project 2

Neste projeto comparámos a performance de carregamento e de queries, sobre um Star Schema Benchmark (SSB), realizadas de 2 formas diferentes, (1) com Postgres e corridas através do Presto e (2) usando Spark-Scala.  

É de notar que acabámos por escolher o Spark em vez do Hadoop-Hive, após testar ambos. Isto deve-se a múltiplas razões justificadas em baixo nas dificuldades encontradas. 

Neste relatório pretendemos demonstrar todos os passos relevantes que tomámos para efetuar o projeto, mostrar os dados recolhidos para esta análise, bem como as conclusões que tirámos através destes. Também temos como objetivo apresentar as dificuldades encontradas. 

Na avaliação de queries, para garantir que os resultados são mais precisos, corremos cada uma 3 vezes, para cada situação, efetuando a média. Relativamente a situações de correr queries em estado “Cold” ou “Hot”, tivemos o cuidado de comparar sempre queries em estado “Hot”. Isto com exceção de uma comparação em particular, em que avaliamos o impacto de correr uma query a “Cold”. 

Como o Presto só está disponível em Unix e necessitamos de várias máquinas para a paralelização do Spark, decidimos utilizar 2 máquinas virtuais Ubuntu.
