
import http from 'k6/http';
import { check } from 'k6';

export const options = {
    vus: 100,
    duration: '10s',
};

export default function () {
    const payload = JSON.stringify({
        post_id: 'post-123',
    });

    const params = {
        headers: {
            'Content-Type': 'application/json',
        },
    };

    const res = http.post(
        'http://localhost:8080/like',
        payload,
        params
    );

    check(res, {
        'like accepted': (r) => r.status === 202,
    });
}
