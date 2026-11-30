"""Standalone MinIO Gold Dashboard (no historical bootstrap manifest or FastAPI)."""
from __future__ import annotations
import io,os
import pandas as pd,pyarrow.parquet as pq,streamlit as st,boto3

st.set_page_config(page_title='Wildfire Lakehouse — Gold',layout='wide')
st.title('Theo dõi nguy cơ cháy rừng — Wildfire Lakehouse')
st.caption('Dữ liệu Gold được đọc trực tiếp từ MinIO. Chỉ số HMS không chứng minh có/không có cháy thực tế.')

@st.cache_resource
def s3():
    return boto3.client('s3',endpoint_url=os.getenv('S3_ENDPOINT','http://minio:9000'),
        aws_access_key_id=os.environ['S3_ACCESS_KEY'],aws_secret_access_key=os.environ['S3_SECRET_KEY'],region_name='us-east-1')

@st.cache_data(ttl=300)
def read_gold(prefix):
    cli=s3(); pages=cli.get_paginator('list_objects_v2').paginate(Bucket='wildfire-gold',Prefix=prefix)
    data=[]
    for page in pages:
        for o in page.get('Contents',[]):
            if not o['Key'].endswith('.parquet'):continue
            obj=cli.get_object(Bucket='wildfire-gold',Key=o['Key'])
            data.append(pq.read_table(io.BytesIO(obj['Body'].read())).to_pandas())
    if not data:raise FileNotFoundError('Gold table missing: '+prefix)
    return pd.concat(data,ignore_index=True)

try:
    s3().head_object(Bucket='wildfire-metadata',Key='published/current.json')
    region=read_gold('serving_v2/gold_region_daily/')
    forest=read_gold('serving_v2/gold_forest_daily/')
    detection=read_gold('dashboard/gold_fire_daily/')
except Exception as exc:
    st.error(f'Chưa có bảng Gold từ pipeline hoặc kết nối MinIO lỗi: {exc}')
    st.stop()

for data in (region,forest,detection):data['date']=pd.to_datetime(data['date'])
start,end=region.date.min(),region.date.max()
selected=st.date_input('Khoảng ngày',value=(start.date(),end.date()),min_value=start.date(),max_value=end.date())
if not isinstance(selected,tuple) or len(selected)!=2:st.stop()
a,b=pd.Timestamp(selected[0]),pd.Timestamp(selected[1])
r=region[(region.date>=a)&(region.date<=b)].copy()
f=forest[(forest.date>=a)&(forest.date<=b)].copy()
d=detection[(detection.date>=a)&(detection.date<=b)].copy()
regions=sorted(r.gacc_name.dropna().unique().tolist())
chosen=st.selectbox('Khu vực GACC',['Tất cả']+regions)
if chosen!='Tất cả':r=r[r.gacc_name==chosen]
if r.empty:st.info('Không có dữ liệu cho lựa chọn này');st.stop()
k1,k2,k3,k4=st.columns(4)
k1.metric('Số khu vực',r.gacc_id.nunique())
k2.metric('Trạm theo ngày (cao nhất)',f.station_count.max() if 'station_count' in f else 'N/A')
k3.metric('HMS detection trong khoảng',f'{int(d.hms_detection_count.sum()):,}')
k4.metric('ERC trung bình',f'{r.avg_erc.mean():.1f}' if 'avg_erc' in r else 'N/A')
t1,t2,t3=st.tabs(['Tổng quan vùng','Khu rừng','HMS theo ngày'])
with t1:
    st.subheader('ERC trung bình theo ngày')
    if 'avg_erc' in r:st.line_chart(r.groupby('date').avg_erc.mean())
    st.dataframe(r.sort_values('date',ascending=False),use_container_width=True)
with t2:
    stations=st.selectbox('Rừng (forest_id)',['Tất cả']+sorted(f.forest_id.dropna().astype(str).unique().tolist()))
    if stations!='Tất cả':f=f[f.forest_id.astype(str)==stations]
    st.dataframe(f.sort_values('date',ascending=False),use_container_width=True)
with t3:
    st.bar_chart(d.groupby('date').hms_detection_count.sum())
    st.caption('Đây là số detection đã được ghi trong fact HMS, không phải số vụ cháy được xác minh.')
st.caption('Bảng dự báo trạm và bản đồ chi tiết có trong Gold predictions; cần kiểm thử parity với Dashboard V2 trước nghiệm thu UI.')

try:
    prediction=read_gold('serving_v2/gold_prediction_region/')
    st.subheader('Dự báo 7 ngày — mô hình XGBoost')
    st.caption('Điểm nguy cơ là điểm mô hình về khả năng có HMS station detection trong 7 ngày sau ngày dự đoán; không phải xác suất cháy đã hiệu chuẩn.')
    st.dataframe(prediction.sort_values('mean_risk_score',ascending=False),use_container_width=True)
except Exception as exc:
    st.warning('Chưa tải được bảng dự báo khu vực: '+str(exc))
