Projeto ETL com Airflow e PostgreSQL
Este projeto implementa um pipeline ETL (Extract, Transform, Load)
utilizando Apache Airflow em containers Docker:

Utilidade:

Arquivos CSV --- Banco PostgreSQL (db-fonte)
	          |
		  |
		  v
	 Transformar os dados
		  |	
		  |
    		  v
Carregar os dados em um Data Warehouse PostgreSQL.
              
Tecnologias Utilizadas:
Python 3.8+
Apache Airflow 2.8.1
PostgreSQL 16
Docker & Docker Compose
Bibliotecas:
pandas
psycopg2

Como Executar o Projeto

Copie os arquivos para um diretório local
			  |
			  |
    		          v
Crie uma pasta e copie todos os arquivos do projeto para ela. 
			  |
			  |
    		          v
Suba os containers(docker-compose up -d)
			  |
			  |
    		          v
Isso iniciará os serviços:

db-fonte → banco com dados local

dw → Data Warehouse (destino)

Airflow (webserver & scheduler)

Acesse o Airflow

URL: http://localhost:8085

Usuário: admin

Senha: admin

Ative a DAG
No painel do Airflow, habilite a DAG extracao-carregamento.
Execute-a manualmente pela primeira vez (Trigger DAG).

Descrição das Tasks
* extrair_csv
Lê o arquivo data/transacoes.csv.
Salva em data_lake/<data>/csv/transacoes.csv.

* extrair_sql
Conecta ao banco db-fonte.
Exporta todas as tabelas para CSV.
Salva em data_lake/<data>/sql/*.csv.

* carregar_postgres
Conecta ao DW.
Cria tabelas automaticamente.
Carrega dados em massa usando COPY.

