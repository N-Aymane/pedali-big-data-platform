FROM python:3.11-slim
RUN pip install --no-cache-dir streamlit==1.39.0 pandas==2.2.3 pyarrow==17.0.0 deltalake==0.20.2 altair==5.4.1
EXPOSE 8502
CMD ["streamlit","run","/opt/pedali/dashboard/app.py","--server.port=8502","--server.address=0.0.0.0","--server.headless=true","--browser.gatherUsageStats=false","--theme.primaryColor=#0B7A75"]
