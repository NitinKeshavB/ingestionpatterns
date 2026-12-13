from collections import OrderedDict


class ITMPProcessMeta:

    def __init__(self, job_id,process_name,process_start_datetime,process_end_datetime,process_status,failure_reason,application_id):
        self.__dict__ = OrderedDict()
        self.__dict__['job_id'] = job_id
        self.__dict__['process_name'] = process_name
        self.__dict__['process_start_datetime'] = process_start_datetime
        self.__dict__['process_end_datetime']=process_end_datetime
        self.__dict__['process_status'] = process_status
        self.__dict__['failure_reason'] = failure_reason
        self.__dict__['application_id'] = application_id

    def __str__(self):
        return ','.join(['{value}'.format(value=self.__dict__.get(key)) for key in self.__dict__]) + '\n'
