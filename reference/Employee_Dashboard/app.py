import streamlit as st
import plotly.express as px
from pyspark.sql import SparkSession, functions as F
st.set_page_config(page_title='Employee Analytics',page_icon='📊',layout='wide')
@st.cache_resource
def backend():
    spark=SparkSession.builder.appName('Employee-Analytics-Dashboard').master('local[4]').config('spark.ui.port','4040').config('spark.sql.shuffle.partitions','4').config('spark.sql.adaptive.enabled','false').getOrCreate()
    spark.sparkContext.setLogLevel('ERROR')
    rows=[(1,'Ravi','IT',50000),(2,'Priya','HR',40000),(3,'Kiran','IT',60000),(4,'Anita','Finance',55000),(5,'Rahul','HR',45000),(6,'Sneha','IT',70000),(7,'Arjun','Finance',65000),(8,'Divya','HR',50000)]
    return spark,spark.createDataFrame(spark.sparkContext.parallelize(rows,4),'id int, name string, department string, salary int')
spark,df=backend()
st.title('Employee Analytics Dashboard')
st.caption('Apache Spark • HR intelligence • Live calculations')
st.sidebar.header('Filters')
dep=st.sidebar.multiselect('Departments',['IT','HR','Finance'],default=['IT','HR','Finance'])
lo,hi=st.sidebar.slider('Salary range (INR)',40000,70000,(40000,70000),5000)
st.sidebar.markdown('[Open Spark UI](http://localhost:4042/jobs/)')
st.sidebar.caption(f'Spark {spark.version} | {spark.sparkContext.master}')
f=df.filter(F.col('department').isin(dep) & F.col('salary').between(lo,hi))
sc=spark.sparkContext
try:
    sc.setJobGroup('HR-KPI','Dashboard: business KPIs')
    k=f.agg(F.count('*').alias('n'),F.sum('salary').alias('pay'),F.avg('salary').alias('avg'),F.max('salary').alias('max')).first()
    sc.setJobGroup('HR-DEPT','Dashboard: department aggregation')
    stats=f.groupBy('department').agg(F.count('*').alias('employees'),F.sum('salary').alias('payroll'),F.avg('salary').alias('average')).orderBy('department').toPandas()
    sc.setJobGroup('HR-ROWS','Dashboard: employee records')
    records=f.orderBy(F.desc('salary')).limit(1000).toPandas()
finally:
    for key in ['spark.jobGroup.id','spark.job.description','spark.job.interruptOnCancel']:
        sc.setLocalProperty(key,None)
for c,(label,value) in zip(st.columns(4),[('Employees',k.n),('Total payroll',f'₹{k.pay or 0:,.0f}'),('Average salary',f'₹{k.avg or 0:,.0f}'),('Highest salary',f'₹{k.max or 0:,.0f}')]): c.metric(label,value)
if k.n:
    a,b=st.columns(2)
    a.plotly_chart(px.bar(stats,x='department',y='payroll',color='department',title='Department payroll'),use_container_width=True)
    b.plotly_chart(px.pie(stats,names='department',values='employees',hole=.5,title='Employee distribution'),use_container_width=True)
    st.plotly_chart(px.bar(records.head(5),x='salary',y='name',color='department',orientation='h',title='Top 5 highest-paid employees'),use_container_width=True)
else: st.info('No employees match the selected filters.')
st.subheader('Employee records')
st.dataframe(records,hide_index=True,use_container_width=True)
st.download_button('Export CSV',records.to_csv(index=False),'employees.csv','text/csv')
