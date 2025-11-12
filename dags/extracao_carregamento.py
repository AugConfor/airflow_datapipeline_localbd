from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import pandas as pd
import os
import psycopg2
from pendulum import timezone


def extrair_csv(**c):
    #le o arquivo transacoes
    df= pd.read_csv("/opt/airflow/data/transacoes.csv")
    #cria um diretorio no datalake
    data= datetime.now().strftime("%Y-%m-%d")
    salvarCaminho= f"/opt/airflow/data_lake/{data}/csv"
    os.makedirs(salvarCaminho, exist_ok=True)
    #salva o arquivo
    nomeDaPasta = f"transacoes.csv"
    caminhoPasta= os.path.join(salvarCaminho, nomeDaPasta)
    df.to_csv(caminhoPasta, index=False)
    c['ti'].xcom_push(key='caminhoDoCsv', value=caminhoPasta)



def extrair_sql(**c):
    conn=psycopg2.connect(
        host="db-fonte",
        port=5432,
        user="data_engineer",
        password="v3rysecur&pas5w0rd",
        database="banvic"
    )
    cursor=conn.cursor()
    
    # Criara uma lista de todas as tabelas do reais do banco banvic
    cursor.execute("""
        SELECT table_name FROM information_schema.tables
        WHERE table_schema='public' AND table_type='BASE TABLE';
    """)
    tabelas=[row[0] for row in cursor.fetchall()]
    
    # Pasta onde ficaram salvo os arquivos Csv
    data=datetime.now().strftime("%Y-%m-%d")
    salvarCaminho=f"/opt/airflow/data_lake/{data}/sql"
    os.makedirs(salvarCaminho, exist_ok=True)
    
    # Salva as tabelas em Csv, separadamente
    for tabela in tabelas:
        df=pd.read_sql(f"SELECT * FROM {tabela};",conn)
        caminhoPasta=os.path.join(salvarCaminho, f"{tabela}.csv")
        df.to_csv(caminhoPasta, index=False)
        
        c['ti'].xcom_push(key=f'caminho_{tabela}', value=caminhoPasta)
    
    cursor.close()
    conn.close()


def carregar_postgres(**c):
    conn = psycopg2.connect(
        host="dw",  
        port=5432,
        user="dw_user",
        password="dw_pass",
        database="dw"
    )
    cursor = conn.cursor()

    data = datetime.now().strftime("%Y-%m-%d")
    caminho = f"/opt/airflow/data_lake/{data}"
    #Lista todos os arquivos das pastas sql e csv
    for percorre in ["sql", "csv"]:
        pasta = os.path.join(caminho, percorre)
        if not os.path.exists(pasta):
            continue
        #percorre os arquivos que terminam em .csv e anota os nomes das tabelas
        for arquivo in os.listdir(pasta):
            if arquivo.endswith(".csv"):
                nomeTabela= arquivo.replace(".csv", "")
                caminhoArquivo= os.path.join(pasta, arquivo)
                df= pd.read_csv(caminhoArquivo)

                # Cria tabelas
                colunas= ", ".join([f"{col} TEXT" for col in df.columns])
                cursor.execute(f"CREATE TABLE IF NOT EXISTS {nomeTabela} ({colunas});"
                )
                conn.commit()

                # Copia os dados e carrega no PostgreSQL
                with open(caminhoArquivo, 'r') as f:
                    cursor.copy_expert(
                        f"COPY {nomeTabela} FROM STDIN WITH CSV HEADER DELIMITER ','",
                        f
                    )
                    conn.commit()

    cursor.close()
    conn.close()

    
default_args ={
    'description':'Uma DAG para extrair dados do arquivo CSV, do arquivo SQL e armazenar-los em um banco de dados PostgreSQL',
    'start_date':datetime(2025,9,2,tzinfo=timezone('America/Sao_Paulo')),
    'catchup':False,   
}

with DAG (
    dag_id='extracao-carregamento',
    default_args=default_args,
    schedule_interval='35 4 * * *',
) as dag:
    
    task_extrair_csv = PythonOperator(
        task_id="extrair_csv",
        python_callable=extrair_csv
    )

    task_extrair_sql = PythonOperator(
        task_id="extrair_sql",
        python_callable=extrair_sql
    )

    task_carregar_dw = PythonOperator(
        task_id="carregar_dw",
        python_callable=carregar_postgres
    )

    [task_extrair_csv, task_extrair_sql] >> task_carregar_dw