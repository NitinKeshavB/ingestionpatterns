from collections import OrderedDict


class ITMPBatchMeta:

    def __init__(self, batch_bundle, source, domain, gdw_delivery_ids,total_refreshed_tables, total_failed_tables, job_start_datetime, job_end_datetime, job_status,
                 job_id, application_id):
        self.__dict__ = OrderedDict()
        self.__dict__['batch_bundle'] = batch_bundle
        self.__dict__['source'] = source
        self.__dict__['domain'] = domain
        self.__dict__['gdw_delivery_ids']=gdw_delivery_ids
        self.__dict__['total_refreshed_tables'] = total_refreshed_tables
        self.__dict__['total_failed_tables'] = total_failed_tables
        self.__dict__['job_start_datetime'] = job_start_datetime
        self.__dict__['job_end_datetime'] = job_end_datetime
        self.__dict__['job_status'] = job_status
        self.__dict__['job_id'] = job_id
        self.__dict__['app_id'] = application_id

    def __str__(self):
        return ','.join(['{value}'.format(value=self.__dict__.get(key)) for key in self.__dict__]) + '\n'
