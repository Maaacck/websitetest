#!/usr/bin/env python
"""Django's command-line utility for administrative tasks."""
import os
import sys
#import multiprocessing
#import signal
#import email_alerts
#import get_creek_data  # Import the email_test module

def main():
    """Run administrative tasks."""
    os.environ.setdefault('DJANGO_SETTINGS_MODULE', 'app.settings')
    try:
        from django.core.management import execute_from_command_line
    except ImportError as exc:
        raise ImportError(
            "Couldn't import Django. Are you sure it's installed and "
            "available on your PYTHONPATH environment variable? Did you "
            "forget to activate a virtual environment?"
        ) from exc

    # Start email_test script as a separate process
 #   email_test_process = multiprocessing.Process(target=email_alerts.main)
 #   email_test_process.start()
    
  #  def terminate_email_test_process(signum, frame):
   #     email_test_process.terminate()
    #    email_test_process.join()

    # Handle termination signals to gracefully shut down the email_test_process
    #signal.signal(signal.SIGINT, terminate_email_test_process)
    #signal.signal(signal.SIGTERM, terminate_email_test_process)


       # Start get_creek_data script as a separate process
    #get_creek_data_process = multiprocessing.Process(target=get_creek_data.main)
    #get_creek_data_process.start()
    
    #def terminate_get_creek_data_process(signum, frame):
    #    get_creek_data_process.terminate()
    #    get_creek_data_process.join()

    # Handle termination signals to gracefully shut down the get_creek_data_process
   # signal.signal(signal.SIGINT, terminate_get_creek_data_process)
   # signal.signal(signal.SIGTERM, terminate_get_creek_data_process)
    

    # Run Django's command-line utility
    execute_from_command_line(sys.argv)

    # Ensure the email_test_process is terminated when Django shuts down
    #terminate_email_test_process(None, None)


if __name__ == '__main__':
    main()
