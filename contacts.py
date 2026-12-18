from config import BASE_URL, get_data, to_dt, load_data
import pandas as pd

#TODO: EXTRACT
df_contacts = get_data(f"{BASE_URL}/api/v4/contacts", "contacts")

#TODO: TRANSFORM
df_contacts = df_contacts.drop(columns=['group_id', 'closest_task_at'])

rows = []
for _, row in df_contacts[['id', '_embedded.tags']].iterrows():
    for t in row['_embedded.tags']:
        rows.append({
            'contact_id': row['id'],
            'tag_id': t['id'],
            'tag_name': t['name']
        })
contact_tags = pd.json_normalize(rows)

rows = []
for _, row in df_contacts[['id', '_embedded.companies']].iterrows():
    for c in row['_embedded.companies']:
        rows.append({
            'contact_id': row['id'],
            'company_id': c['id']
        })
contact_companies = pd.json_normalize(rows)

df_contacts['custom_fields_values'] = df_contacts['custom_fields_values'].apply(
    lambda x: x if isinstance(x, list) else []
)

rows = []
for _, row in df_contacts[['id', 'custom_fields_values']].iterrows():
    for f in row['custom_fields_values']:
        for v in f['values']:
            rows.append({
                'contact_id': row['id'],
                'field_id': f['field_id'],
                'field_name': f['field_name'],
                'field_code': f.get('field_code'),
                'value': v['value'],
                'enum_code': v.get('enum_code')
            })
contact_fields = pd.json_normalize(rows)

df_contacts = df_contacts.drop(columns=['custom_fields_values', '_embedded.tags', '_embedded.companies'])

df_contacts['created_at'] = to_dt(df_contacts['created_at'])
df_contacts['updated_at'] = to_dt(df_contacts['updated_at'])

df_contacts
contact_tags
contact_companies
contact_fields

#TODO: LOAD
load_data(df_contacts, 'contacts')
load_data(contact_tags, 'contact_tags')
load_data(contact_companies, 'contact_companies')
load_data(contact_fields, 'contact_fields')