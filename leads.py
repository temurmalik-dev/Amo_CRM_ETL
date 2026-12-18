from config import BASE_URL, get_data, to_dt, load_data
import pandas as pd

#TODO: EXTRACT
df_leads = get_data(f"{BASE_URL}/api/v4/leads", "leads")

#TODO: TRANSFORM
df_leads = df_leads.drop(columns=['group_id', 'loss_reason_id', 'updated_by', 'closed_at',
                                  'closest_task_at', 'custom_fields_values', 'score',
                                  'labor_cost'])

rows = []
for _, row in df_leads[['id', '_embedded.tags']].iterrows():
    for t in row['_embedded.tags']:
        rows.append({
            'lead_id': row['id'],
            'tag_id': t['id'],
            'tag_name': t['name']
        })
lead_tags = pd.json_normalize(rows)

rows = []
for _, row in df_leads[['id', '_embedded.companies']].iterrows():
    for c in row['_embedded.companies']:
        rows.append({
            'lead_id': row['id'],
            'company_id': c['id']
        })
lead_companies = pd.json_normalize(rows)

df_leads = df_leads.drop(columns=['_embedded.tags', '_embedded.companies'])

df_leads['created_at'] = to_dt(df_leads['created_at'])
df_leads['updated_at'] = to_dt(df_leads['updated_at'])

df_leads
lead_companies
lead_tags


#TODO: LOAD
load_data(df_leads, 'leads')
load_data(lead_tags, 'lead_tags')
load_data(lead_companies, 'lead_companies')