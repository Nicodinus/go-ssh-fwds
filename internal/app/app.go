package app

import (
	"context"
	"flag"
	"fmt"
	"io"
	"net"
	"nicodinus/go-ssh-fwds/pkg/concurrent_map"
	"nicodinus/go-ssh-fwds/pkg/utils"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/sirupsen/logrus"
	"golang.org/x/crypto/ssh"
)

type AppSshClient struct {
	isClosed    atomic.Bool
	closeReason error
	client      *ssh.Client
}

type App struct {

	// app
	config *YamlConfig

	// fields for app operation
	shutdownWg        sync.WaitGroup
	shutdownWgCounter atomic.Uint32
	mainCtx           context.Context
	shutdownFn        context.CancelFunc
	isShutdownPending atomic.Bool

	//
	localListeners []*net.Listener
	sshClients     *concurrent_map.ConcurrentMap[int, *AppSshClient]
}

func (app *App) parseConfig() error {

	configPathPtr := flag.String("config", "config.yml", "Path to yaml config file.")
	flag.Parse()

	var err error
	//config, err = ParseConfigFromEnv()
	app.config, err = ParseConfigFromYaml(*configPathPtr)
	if err != nil {
		logrus.Fatalln(err)
	}

	logLevel, err := logrus.ParseLevel(app.config.LogLevel)
	if err != nil {
		logrus.Fatalln(err)
	}
	logrus.SetLevel(logLevel)

	if logrus.IsLevelEnabled(logrus.DebugLevel) {
		for _, server := range app.config.Servers {
			logrus.Debugf("Server %s@%s:%d key %s forwards: %+v", server.User, server.Host, server.Port, server.PrivateKeyPath, server.Forwards)
		}
	}

	return nil
}

func (app *App) setInterruptHook() {
	c := make(chan os.Signal, 2)
	signal.Notify(c, syscall.SIGINT, syscall.SIGTERM)
	go func() {

		sig := <-c
		logrus.Warnf("Received `%s` command. Waiting for current processing to finish...", sig)
		app.Shutdown()

		sig = <-c
		logrus.Fatalf("Forcibly stopped by `%s` command", sig)

	}()
}

func (app *App) shutdownComplete() {

	counter := app.shutdownWgCounter.Load()
	if counter == 1 {
		logrus.Info("App gracefully shutdown")
	} else if counter < 1 {
		return
	}

	app.shutdownWgCounter.Store(counter - 1)
	app.shutdownWg.Done()
}

func (app *App) runHandler() {

	// defer func() {
	// 	app.Shutdown()
	// 	app.shutdownComplete()
	// }()

	for serverIndex, server := range app.config.Servers {
		for forwardIndex, forward := range server.Forwards {
			switch forward.Type {
			case "tcp":

				localListener, err := net.Listen("tcp", forward.LocalAddress)
				if err != nil {
					logrus.Fatalf("net.Listen failed: %v", err)
				}
				app.localListeners = append(app.localListeners, &localListener)
				logrus.Debugf("Listen %s", localListener.Addr().String())

				go func(listener *net.Listener, serverIndex, forwardIndex int) {

					for !app.IsShutdownPending() {

						localConnection, err := (*listener).Accept()
						if err != nil {
							if app.IsShutdownPending() {
								logrus.Debugf("Listener %s closed", (*listener).Addr().String())
								return
							}
							logrus.Fatalf("listen.Accept failed: %v", err)
						}
						logrus.Debugf("Accept %s", localConnection.RemoteAddr().String())

						sshClient, ok := app.sshClients.Load(serverIndex)
						if !ok {
							logrus.Errorf("Can't find ssh client for server index %d", serverIndex)
							localConnection.Close()
							continue
						}

						forward := &app.config.Servers[serverIndex].Forwards[forwardIndex]

						sshRemoteConnection, err := sshClient.client.Dial(forward.Type, forward.RemoteAddress)
						if err != nil {
							logrus.Errorf("Can't establish ssh remote connection: %v", err)
							localConnection.Close()
							continue
						}

						logrus.Debugf("Start forward %s to %s://%s over ssh %s", localConnection.RemoteAddr().String(), forward.Type, forward.RemoteAddress, sshClient.client.RemoteAddr().String())

						// Copy localConnection.Reader to sshRemoteConnection.Writer
						go func(localConnection, sshRemoteConnection *net.Conn) {

							_, err = io.Copy(*sshRemoteConnection, *localConnection)
							defer func() {
								(*sshRemoteConnection).Close()
								logrus.Debugf("Forward connection %s://%s over ssh %s closed for %s", forward.Type, forward.RemoteAddress, sshClient.client.RemoteAddr().String(), (*localConnection).RemoteAddr().String())
							}()

							if err != nil {
								if !app.IsShutdownPending() {
									logrus.Errorf("io.Copy failed: %v", err)
								}
								(*localConnection).Close()
							}

						}(&localConnection, &sshRemoteConnection)

						// Copy sshRemoteConnection.Reader to localConnection.Writer
						go func(localConnection, sshRemoteConnection *net.Conn) {

							_, err = io.Copy(*localConnection, *sshRemoteConnection)
							defer func() {
								(*localConnection).Close()
								logrus.Debugf("Connection %s closed", (*localConnection).RemoteAddr().String())
							}()

							if err != nil {
								if !app.IsShutdownPending() {
									logrus.Errorf("io.Copy failed: %v", err)
								}
								(*sshRemoteConnection).Close()
							}

						}(&localConnection, &sshRemoteConnection)

					}

				}(&localListener, serverIndex, forwardIndex)

			default:
				logrus.Fatalf("Unsupported forward connection type %s", forward.Type)
			}
		}
	}

	for serverIndex := range app.config.Servers {
		go func(serverIndex int) {

			server := &app.config.Servers[serverIndex]

			privateKey, err := os.ReadFile(server.PrivateKeyPath)
			if err != nil {
				logrus.Fatalf("Unable to read private key: %v", err)
			}

			signer, err := ssh.ParsePrivateKey(privateKey)
			if err != nil {
				logrus.Fatalf("Unable to parse private key: %v", err)
			}

			for !app.IsShutdownPending() {

				sshClientConnection, err := ssh.Dial("tcp", fmt.Sprintf("%s:%d", server.Host, server.Port), &ssh.ClientConfig{
					Timeout:         time.Second * time.Duration(server.ConnectTimeoutSec),
					User:            server.User,
					Auth:            []ssh.AuthMethod{ssh.PublicKeys(signer)},
					HostKeyCallback: ssh.InsecureIgnoreHostKey(),
				})
				if err != nil {
					logrus.Errorf("ssh.Dial failed: %v", err)
					time.Sleep(time.Duration(app.config.Servers[serverIndex].ReconnectIntervalSec) * time.Second)
					continue
				}
				logrus.Debugf("Ssh connection with %s established", sshClientConnection.RemoteAddr().String())

				appSshClient := &AppSshClient{
					client: sshClientConnection,
				}
				app.sshClients.Store(serverIndex, appSshClient)

				closeCh := make(chan error, 1)

				go func() {

					err := sshClientConnection.Conn.Wait()

					defer func() {
						closeCh <- err
						close(closeCh)
					}()

					appSshClient.isClosed.Store(true)
					if err != nil {
						if app.IsShutdownPending() {
							logrus.Debugf("Client ssh connection %s closed", sshClientConnection.RemoteAddr().String())
							return
						}
						appSshClient.closeReason = err
						logrus.Errorf("Client ssh connection closed, reason: %v", err)
					}
				}()

				timeout := time.Duration(app.config.Servers[serverIndex].Execute.TimeoutSec) * time.Second
				timeoutTimer := time.NewTimer(timeout)
				timeoutTimer.Stop()
				defer timeoutTimer.Stop()

				go func() {

					<-timeoutTimer.C
					logrus.Warnf("Close ssh connection with %s due to timeout", sshClientConnection.RemoteAddr().String())
					sshClientConnection.Close()

				}()

				for !app.IsShutdownPending() && !appSshClient.isClosed.Load() {

					utils.SafeTimerReset(timeoutTimer, timeout, true)
					sshClientSession, err := sshClientConnection.NewSession()
					utils.SafeTimerReset(timeoutTimer, timeout, false)

					if err != nil {
						if app.IsShutdownPending() {
							return
						}
						logrus.Errorf("ssh.NewSession failed: %v", err)
						sshClientConnection.Close()
						break
					}

					utils.SafeTimerReset(timeoutTimer, timeout, true)
					response, err := sshClientSession.CombinedOutput(app.config.Servers[serverIndex].Execute.Command)
					sshClientSession.Close()
					utils.SafeTimerReset(timeoutTimer, timeout, false)

					if err != nil {
						if app.IsShutdownPending() {
							return
						}
						logrus.Errorf("Remote execute at %s command failed: %v", sshClientConnection.RemoteAddr().String(), err)
						sshClientConnection.Close()
						break
					}

					logrus.Tracef("Remote execute at %s command response:\n%s", sshClientConnection.RemoteAddr().String(), string(response))

					time.Sleep(time.Duration(app.config.Servers[serverIndex].Execute.IntervalSec) * time.Second)

				}

				<-closeCh
				app.sshClients.Delete(serverIndex)

				time.Sleep(time.Duration(app.config.Servers[serverIndex].ReconnectIntervalSec) * time.Second)

			}

		}(serverIndex)
	}

}

func (app *App) Shutdown() {

	app.isShutdownPending.Store(true)
	app.shutdownFn()

	for _, localListener := range app.localListeners {
		(*localListener).Close()
	}
	app.localListeners = app.localListeners[:0]

	for _, sshClient := range app.sshClients.Iterator() {
		sshClient.client.Close()
	}
	app.sshClients.Clear()

	time.Sleep(500 * time.Millisecond)

	app.shutdownComplete()
}

func (app *App) IsShutdownPending() bool {
	return app.isShutdownPending.Load()
}

func (app *App) Wait() {
	app.shutdownWg.Wait()
}

func Run() *App {

	app := App{
		sshClients: concurrent_map.NewConcurrentMap[int, *AppSshClient](),
	}

	logrus.SetFormatter(&logrus.TextFormatter{
		FullTimestamp:          true,
		TimestampFormat:        time.DateTime,
		DisableLevelTruncation: true,
	})

	if err := app.parseConfig(); err != nil {
		logrus.Fatalln(err)
	}

	app.mainCtx, app.shutdownFn = context.WithCancel(context.Background())
	app.setInterruptHook()

	app.shutdownWg.Add(1)
	app.shutdownWgCounter.Store(1)
	logrus.Info("App initialized and running")
	go app.runHandler()

	return &app
}
