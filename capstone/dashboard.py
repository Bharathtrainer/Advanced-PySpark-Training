# dashboard.py
import streamlit as st
import pandas as pd
from pathlib import Path
st.set_page_config(page_title='Retail ETL',layout='wide')
st.title('Retail Intelligence Dashboard')
root=Path(st.text_input('Run directory',r'C:\PySpark-Training\Retail-ETL\run-REPLACE'))
st.button('Refresh data')
if not (root/'gold/region_summary').exists():
    st.info('Enter the actual run directory generated in Lab 1.'); st.stop()
regions=pd.read_parquet(root/'gold/region_summary')
products=pd.read_parquet(root/'gold/product_summary')
a,b,c=st.columns(3)
a.metric('Transactions',f"{regions.transactions.sum():,}")
b.metric('Revenue',f"₹{regions.revenue.sum():,}")
c.metric('Products',f"{len(products):,}")
st.bar_chart(regions.set_index('region')['revenue'])
st.subheader('Image quality')
st.dataframe(products['status'].value_counts().rename('products'))
st.subheader('Top products with valid images')
for col,(_,r) in zip(st.columns(3),products[products.status=='VALID'].nlargest(3,'revenue').iterrows()):
    col.image(str(root/'raw/images'/f'product_{int(r.product_id):03d}.png'))
    col.write(f"{r.product_name} — ₹{r.revenue:,}")
st.subheader('Finalized streaming windows')
window_path=root/'stream_output/windows'
if window_path.exists():
    try:
        w=pd.read_parquet(window_path)
        if not w.empty:
            st.dataframe(w.sort_values('window_start'))
            st.bar_chart(w.groupby('window_start')['revenue'].sum())
    except (OSError,ValueError) as exc:
        st.warning(f'Windows not yet readable: {exc}')
