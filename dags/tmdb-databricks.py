from airflow.decorators import task,dag
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup
from airflow.utils.trigger_rule import TriggerRule
from airflow.models import Variable
from airflow.hooks.base import BaseHook
import requests
import pandas as pd
import pendulum
from typing import Any,Dict,List
import json
from pathlib import Path
import os

@dag(
    dag_id = 'dag_tmdb_databricks',
    description= 'The dag desenvolep with objective load data tmdb to Databricks Cloud',
    schedule=None,
    catchup=False,
    start_date=pendulum.datetime(2026,11,8,tz='America/Sao_Paulo')
)

def dag_tmdb():
    with TaskGroup('Authentification') as authetification:
        @task
        def authentication_TMDB():

            connection_authentication = BaseHook.get_connection('url-authentication-TMDB')
            url = connection_authentication.host

            params = {
                'api_key' : Variable.get('api-key-TMDB')
            }
            response = requests.get(url,params=params)

            return response.status_code
        
        auth = authentication_TMDB()

    with TaskGroup('Get-Data-Film') as get_information:

        @task(trigger_rule=TriggerRule.ONE_SUCCESS)
        def requests_genres():

            connection_genres = BaseHook.get_connection('url-genero')
            url = connection_genres.host

            params = {
                'api_key': Variable.get('api-key-TMDB')
            }

            response = requests.get(url,params=params)
            return response.json()
        
        genres_data = requests_genres()
        
        @task
        def request_film():

            connection_film = BaseHook.get_connection('url-movie-TMDB')
            url = connection_film.host
            
            params = {
                'api_key' : Variable.get('api-key-TMDB')
            }
            response = requests.get(url,params=params)
            return response.json()

        film_data = request_film()

    with TaskGroup('Transformation-Data') as transformation_data:
        @task
        def dropped_column(response_film: Dict[str,Any]):
            film = response_film.get('results',[])

            df_film = pd.DataFrame(film)

            df_film.drop(columns=['adult','backdrop_path','poster_path','video'],inplace=True)

            return df_film.to_dict(orient='records')

        
        film_data_dropp =  dropped_column(film_data)

    with TaskGroup('Loading-Volume-Data') as loading_volume:
        @task
        def subir_volume_genero(data_genres : List[Dict[str,Any]]) -> str:
            conn = BaseHook.get_connection('databricks')
            host = conn.host
            token = Variable.get('token-databricks')

            caminho_volume = "/Volumes/tmdb/default/tmdb/genres.json"

            headers = {
                "Authorization" : f"Bearer {token}",
                "Content-Type" : "application/octet-stream"
            }

            url = f'{host}/api/2.0/fs/files{caminho_volume}'

            data = "\n".join(json.dumps(item,ensure_ascii=False) for item in data_genres['genres']) 

            response = requests.put(url,headers=headers,data=data.encode('utf-8'))
            response.raise_for_status()
        
        subir_volume_genero(genres_data)

        @task
        def subir_volume_film(data_film: pd.DataFrame) -> str:
            conn = BaseHook.get_connection('databricks')
            host = conn.host
            token = Variable.get('token-databricks')

            caminho_volume = '/Volumes/tmdb/default/tmdb/film.json'

            headers = {
                "Authorization" : f"Bearer {token}",
                "Content-Type" : "application/octet-stream"
            }

            url = f'{host}/api/2.0/fs/files/{caminho_volume}'

            data = '\n'.join(json.dumps(item,ensure_ansii=False) for item in data_film)

            response = requests.put(url,headers=headers,data=data.encode('utf-8'))
            response.raise_for_status()

        
        subir_volume_film(film_data_dropp)

        

    authetification >> get_information >> transformation_data >> loading_volume


dag_tmdb()