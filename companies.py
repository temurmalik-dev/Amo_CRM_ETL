from config import BASE_URL, get_data, to_dt, load_data
import pandas as pd

#TODO: EXTRACT
df_companies = get_data(f"{BASE_URL}/api/v4/companies", "companies")

#TODO: TRANSFORM
df_companies = df_companies.drop(columns=['group_id', 'closest_task_at'])

rows = []
for _, row in df_companies[['id', '_embedded.tags']].iterrows():
    for t in row['_embedded.tags']:
        rows.append({
            'company_id': row['id'],
            'tag_id': t['id'],
            'tag_name': t['name']
        })
company_tags = pd.json_normalize(rows)

df_companies['custom_fields_values'] = df_companies['custom_fields_values'].apply(
    lambda x: x if isinstance(x, list) else []
)

rows = []
for _, row in df_companies[['id', 'custom_fields_values']].iterrows():
    for f in row['custom_fields_values']:
        for v in f['values']:
            rows.append({
                'company_id': row['id'],
                'field_id': f['field_id'],
                'field_name': f['field_name'],
                'field_code': f.get('field_code'),
                'value': v['value'],
                'enum_code': v.get('enum_code')
            })
company_fields = pd.json_normalize(rows)

df_companies = df_companies.drop(columns=['custom_fields_values', '_embedded.tags'])

df_companies['created_at'] = to_dt(df_companies['created_at'])
df_companies['updated_at'] = to_dt(df_companies['updated_at'])

df_companies
company_fields
company_tags

#TODO: LOAD
load_data(df_companies, 'companies')
load_data(company_tags, 'company_tags')
load_data(company_fields, 'company_fields')