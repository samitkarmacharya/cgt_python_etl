import requests
import base64
from bs4 import BeautifulSoup

class TokenFetcher:
    def __init__(self, host_url, tgt_request_url, pgt_request_url, pgt_url, username, password):
        self.host_url = host_url
        self.tgt_request_url = tgt_request_url
        self.pgt_request_url = pgt_request_url
        self.pgt_url = pgt_url
        self.username = username
        self.password = password
        self.headers = {
            "Content-Type": "application/x-www-form-urlencoded"
        }

    def get_tgt_url(self):
        tgt_post_data = {
            'username': self.username,
            'password': self.password,
            'hostUrl': self.host_url
        }
        try:
            tgt_response = requests.post(self.tgt_request_url, data=tgt_post_data, headers=self.headers)
            tgt_response.raise_for_status()  # raise http error for 4xx/5xx responses

            if tgt_response.status_code == 201:
                tgt_url = BeautifulSoup(tgt_response.text, 'html.parser').find('form').get('action')
                return tgt_url
            else:
                print(f"Error: Expected status code 201, got {tgt_response.status_code}")
                return None
        except requests.exceptions.RequestException as e:
            print(f"Request failed: {e}")
            return None

    def get_st_token(self, tgt_url):
        st_post_data = {
            'service': 'https://' + self.host_url,
        }
        try:
            st_response = requests.post(tgt_url, data=st_post_data, headers=self.headers)
            st_response.raise_for_status()  # raise http error for 4xx/5xx responses

            if st_response.status_code == 200:
                st_ticket = st_response.text
                return st_ticket
            else:
                print(f"Error: Expected status code 200, got {st_response.status_code}")
                return None
        except requests.exceptions.RequestException as e:
            print(f"Request failed: {e}")
            return None

    def get_pgt_token(self, st_ticket):
        pgt_post_data = {
            'service': 'https://' + self.host_url,
            'ticket': st_ticket,
            'pgtUrl': self.pgt_url
        }
        try:
            pgt_response = requests.post(self.pgt_request_url, data=pgt_post_data, headers=self.headers)
            pgt_response.raise_for_status()  # raise http error for 4xx/5xx responses

            if pgt_response.status_code == 200:
                pgtIou_token = BeautifulSoup(pgt_response.text, "xml").find('cas:proxyGrantingTicket').text
                return pgtIou_token
            else:
                print(f"Error: Expected status code 200, got {pgt_response.status_code}")
                return None
        except requests.exceptions.RequestException as e:
            print(f"Request failed: {e}")
            return None

    def get_token(self):
        tgt_url = self.get_tgt_url()
        if not tgt_url:
            return None

        st_ticket = self.get_st_token(tgt_url)
        if not st_ticket:
            return None

        pgtIou_token = self.get_pgt_token(st_ticket)
        if not pgtIou_token:
            return None

        return pgtIou_token
