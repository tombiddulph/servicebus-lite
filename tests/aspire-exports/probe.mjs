const messaging = process.env.MESSAGING_CONNECTION_STRING;
const admin = process.env.MESSAGING_ADMIN_CONNECTION_STRING;
const endpoint = value => /^Endpoint=sb:\/\/([^;]+:\d+);/.exec(value)?.[1];

if (!endpoint(messaging) || !endpoint(admin) || endpoint(messaging) === endpoint(admin) ||
    messaging !== process.env.ConnectionStrings__messaging ||
    ![messaging, admin].every(value => value.includes('UseDevelopmentEmulator=true;'))) {
    throw new Error('Missing or invalid ServiceBus Lite connection properties');
}
