# consumers/alert_notifier.py
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
import json
from kafka import KafkaConsumer
import logging

class AlertNotifier:
    def __init__(self):
        self.consumer = KafkaConsumer(
            'alerts',
            bootstrap_servers='localhost:9092',
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            group_id='alert-notifier-group'
        )
        
        # Email configuration
        self.smtp_server = "smtp.gmail.com"
        self.smtp_port = 587
        self.email_from = "your-email@gmail.com"
        self.email_password = "your-app-password"
        
    def send_email_alert(self, alert, recipient):
        """Send email alert"""
        try:
            msg = MIMEMultipart()
            msg['From'] = self.email_from
            msg['To'] = recipient
            msg['Subject'] = f"Stock Alert: {alert['symbol']} - {alert['alert_type']}"
            
            body = f"""
            Symbol: {alert['symbol']}
            Alert Type: {alert['alert_type']}
            Message: {alert['message']}
            Priority: {alert['priority']}
            Time: {alert['timestamp']}
            
            Data: {json.dumps(alert['data'], indent=2)}
            """
            
            msg.attach(MIMEText(body, 'plain'))
            
            server = smtplib.SMTP(self.smtp_server, self.smtp_port)
            server.starttls()
            server.login(self.email_from, self.email_password)
            server.send_message(msg)
            server.quit()
            
            logging.info(f"Email alert sent to {recipient}")
            
        except Exception as e:
            logging.error(f"Failed to send email: {e}")
    
    def run(self):
        """Process alerts and send notifications"""
        logging.info("Starting Alert Notifier...")
        
        for message in self.consumer:
            alert = message.value
            
            # Only send high priority alerts
            if alert['priority'] in ['high', 'critical']:
                # Get user preferences from database
                # For demo, use hardcoded email
                self.send_email_alert(alert, "user@example.com")
                
                # Could also integrate with SMS services like Twilio
                # self.send_sms_alert(alert, phone_number)

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    notifier = AlertNotifier()
    notifier.run()