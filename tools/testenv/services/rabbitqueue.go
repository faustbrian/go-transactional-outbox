package services

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"time"
)

// The native Queue producer requires AMQPS. Use the same locked broker image
// as Streams, with a separate node and no management or Streams plugins.
func startRabbitQueue(ctx context.Context, manager Manager, lease *Lease, token string) error {
	if !filepath.IsAbs(manager.Workspace) {
		return errors.New("RabbitMQ Queue requires an absolute task workspace")
	}
	secret := secretGenerator(manager.Secret)
	user, err := secret(8)
	if err != nil || len(user) != 16 || !hexSecret(user) {
		return errors.New("cannot generate RabbitMQ Queue identity")
	}
	password, err := secret(24)
	if err != nil || len(password) != 48 || !hexSecret(password) {
		return errors.New("cannot generate RabbitMQ Queue credential")
	}
	name := "golib-rabbitqueue-" + token
	directory := filepath.Join(manager.Workspace, name)
	if err := writeRabbitQueueFiles(manager, directory, user, password); err != nil {
		return err
	}

	// The Docker host may own the bind mount under a different UID. Only the
	// container's broker user can read the copied private key and configuration.
	args := []string{"run", "--detach", "--name", name, "--label", "golib.task=" + token,
		"-p", "127.0.0.1::5671", "--user", "0:0",
		"--mount", "type=bind,source=" + directory + ",target=/fixture,readonly",
		"--entrypoint", "sh", rabbitStreamImage, "-ec",
		`umask 077
cp /fixture/server.key /fixture/server.crt /fixture/ca.crt /fixture/rabbitmq.conf /etc/rabbitmq/
chown rabbitmq:rabbitmq /etc/rabbitmq/server.key /etc/rabbitmq/server.crt /etc/rabbitmq/ca.crt /etc/rabbitmq/rabbitmq.conf
umask 022
exec docker-entrypoint.sh rabbitmq-server`}
	if err := manager.Process(ctx, "docker", args, nil, io.Discard, io.Discard); err != nil {
		return fmt.Errorf("start RabbitMQ Queue broker: %w", err)
	}
	lease.containers = append(lease.containers, name)
	image, err := manager.imageIdentity(ctx, name, rabbitStreamImage)
	if err != nil {
		return err
	}
	port, err := manager.containerPort(ctx, name, 5671)
	if err != nil {
		return err
	}
	fixture := definition{name: "rabbitqueue", readyCommand: []string{"gosu", "rabbitmq", "rabbitmq-diagnostics", "-q", "check_port_listener", "5671"}}
	if err := manager.waitReady(ctx, fixture, name, port); err != nil {
		return err
	}
	lease.environment["RABBITQUEUE_TEST_CA"] = filepath.Join(directory, "ca.crt")
	lease.environment["RABBITQUEUE_TEST_USER"] = user
	lease.environment["RABBITQUEUE_TEST_PASSWORD"] = password
	lease.environment["RABBITQUEUE_TEST_PORT"] = port
	lease.identities[fixture.name] = image
	return nil
}

func writeRabbitQueueFiles(manager Manager, directory, user, password string) error {
	files := manager.Files
	if files == nil {
		files = operatingFiles{}
	}
	if err := files.MkdirAll(directory, 0700); err != nil {
		return fmt.Errorf("create RabbitMQ Queue workspace: %w", err)
	}
	material, err := newLoopbackTLSMaterial(time.Now())
	if err != nil {
		return err
	}
	settings := "default_user = " + user + "\ndefault_pass = " + password + "\n" + `listeners.tcp = none
listeners.ssl.default = 5671
ssl_options.cacertfile = /etc/rabbitmq/ca.crt
ssl_options.certfile = /etc/rabbitmq/server.crt
ssl_options.keyfile = /etc/rabbitmq/server.key
ssl_options.verify = verify_peer
ssl_options.fail_if_no_peer_cert = false
`
	for name, contents := range map[string][]byte{
		"ca.crt": material.authority, "server.crt": material.certificate, "server.key": material.key, "rabbitmq.conf": []byte(settings),
	} {
		if err := files.WriteFile(filepath.Join(directory, name), contents, 0600); err != nil {
			return fmt.Errorf("write RabbitMQ Queue %s: %w", name, err)
		}
	}
	return nil
}
