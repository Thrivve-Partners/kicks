require 'spec_helper'
require 'gzip_helper'
require 'sneakers'
require 'serverengine'

describe Sneakers::Publisher do
  let :pub_vars do
    {
      :prefetch => 25,
      :durable => true,
      :ack => true,
      :heartbeat => 2,
      :vhost => '/',
      :exchange => "sneakers",
      :exchange_type => :direct,
      :exchange_arguments => { 'x-arg' => 'value' }
    }
  end

  describe '#publish' do
    before do
      Sneakers.clear!
      Sneakers.configure(:log => 'sneakers.log')
    end

    it 'should publish a message to an exchange' do
      xchg = Object.new
      mock(xchg).publish('test msg', { routing_key: 'downloads' })

      p = Sneakers::Publisher.new
      p.instance_variable_set(:@exchange, xchg)

      mock(p).ensure_connection! {}
      p.publish('test msg', to_queue: 'downloads')
    end

    it 'should publish with the persistence specified' do
      xchg = Object.new
      mock(xchg).publish('test msg', { routing_key: 'downloads', persistence: true })

      p = Sneakers::Publisher.new
      p.instance_variable_set(:@exchange, xchg)

      mock(p).ensure_connection! {}
      p.publish('test msg', to_queue: 'downloads', persistence: true)
    end

    it 'should publish with arbitrary metadata specified' do
      xchg = Object.new
      mock(xchg).publish('test msg', { routing_key: 'downloads', expiration: 1, headers: {foo: 'bar'} })

      p = Sneakers::Publisher.new
      p.instance_variable_set(:@exchange, xchg)

      mock(p).ensure_connection! {}
      p.publish('test msg', to_queue: 'downloads', expiration: 1, headers: {foo: 'bar'})
    end

    it 'should not reconnect if already connected' do
      xchg = Object.new
      mock(xchg).publish('test msg', { routing_key: 'downloads' })

      p = Sneakers::Publisher.new
      p.instance_variable_set(:@exchange, xchg)

      mock(p).connected? { true }
      mock(p).connect!.times(0)

      p.publish('test msg', to_queue: 'downloads')
    end

    it 'should connect to rabbitmq configured on Sneakers.configure' do
      logger = Logger.new('/dev/null')
      Sneakers.configure(
        amqp: 'amqp://someuser:somepassword@somehost:5672',
        heartbeat: 1,
        exchange: 'another_exchange',
        exchange_options: { :type => :topic, :arguments => { 'x-arg' => 'value' } },
        log: logger,
        properties: { key: "value" },
        durable: false)

      channel = Object.new
      mock(channel).exchange('another_exchange', type: :topic, durable: false, :auto_delete => false, arguments: { 'x-arg' => 'value' }) do
        mock(Object.new).publish('test msg', { routing_key: 'downloads' })
      end

      bunny = Object.new
      mock(bunny).start
      mock(bunny).create_channel { channel }

      mock(Bunny).new('amqp://someuser:somepassword@somehost:5672', heartbeat: 1, vhost: '/', logger: logger, properties: { key: "value" }) { bunny }

      p = Sneakers::Publisher.new

      p.publish('test msg', to_queue: 'downloads')
    end

    describe 'externally instantiated bunny session' do
      let(:my_vars) { pub_vars.merge(to_queue: 'downloads') }
      before do
        logger = Logger.new('/dev/null')
        channel = Object.new
        exchange = Object.new
        existing_session = Bunny.new

        mock(existing_session).start
        mock(existing_session).create_channel { channel }

        mock(channel).exchange('another_exchange', type: :topic, durable: false, :auto_delete => false, arguments: { 'x-arg' => 'value' }) do
          exchange
        end

        mock(exchange).publish('test msg', my_vars)

        Sneakers.configure(
          connection: existing_session,
          heartbeat: 1, exchange: 'another_exchange',
          exchange_type: :topic,
          exchange_arguments: { 'x-arg' => 'value' },
          log: logger,
          durable: false
        )
        @existing_session = existing_session
        @exchange = exchange
        @channel = channel
      end

      it 'can handle an existing connection object' do
        p = Sneakers::Publisher.new
        p.publish('test msg', my_vars)
        _(p.instance_variable_get(:@bunny)).must_equal @existing_session
      end

      it 'can handle an existing connection function' do
        @existing_session.start
        p = Sneakers::Publisher.new(connection: ->() { @existing_session })
        p.publish('test msg', my_vars)
        _(p.instance_variable_get(:@bunny)).must_equal @existing_session
      end

      it 'can handle an existing connection that is online' do
        p = Sneakers::Publisher.new
        p.publish('test msg', my_vars)
        _(p.instance_variable_get(:@bunny)).must_equal @existing_session
        mock(@existing_session).connected? { true }
        mock(@exchange).publish('test msg 2', my_vars)
        p.publish('test msg 2', my_vars)
      end

      it 'can handle an existing connection that goes offline' do
        p = Sneakers::Publisher.new
        p.publish('test msg', my_vars)
        _(p.instance_variable_get(:@bunny)).must_equal @existing_session
        mock(@existing_session).connected? { false }
        mock(@existing_session).start
        mock(@existing_session).create_channel { @channel }
        mock(@channel).exchange('another_exchange', type: :topic, durable: false, :auto_delete => false, arguments: { 'x-arg' => 'value' }) do
          @exchange
        end
        mock(@exchange).publish('test msg 2', my_vars)
        p.publish('test msg 2', my_vars)
      end
    end

    describe 'reconnecting' do
      def online_session
        session = Object.new
        channel = Object.new
        exchange = Object.new
        stub(session).connected? { true }
        stub(session).recovering_from_network_failure? { false }
        stub(session).create_channel { channel }
        stub(channel).exchange { exchange }
        stub(exchange).publish
        session
      end

      it 'tries a connection function again after it raised' do
        session = online_session
        failing = true
        p = Sneakers::Publisher.new(connection: ->() {
          raise Bunny::TCPConnectionFailedForAllHosts if failing
          session
        })
        _ { p.publish('test msg', to_queue: 'downloads') }.must_raise Bunny::TCPConnectionFailedForAllHosts

        failing = false
        p.publish('test msg', to_queue: 'downloads')
        _(p.instance_variable_get(:@bunny)).must_equal session
      end

      it 'waits for Bunny to recover a session from a connection function' do
        session = online_session
        connection = Object.new
        mock(connection).call { session }
        p = Sneakers::Publisher.new(connection: connection)
        p.publish('test msg', to_queue: 'downloads')

        stub(session).connected? { false }
        stub(session).recovering_from_network_failure? { true }
        p.publish('test msg', to_queue: 'downloads')
      end

      it 'waits for Bunny to recover a session it created' do
        session = online_session
        stub(session).start
        p = Sneakers::Publisher.new
        mock(p).create_bunny_connection { session }
        p.publish('test msg', to_queue: 'downloads')

        stub(session).connected? { false }
        stub(session).recovering_from_network_failure? { true }
        p.publish('test msg', to_queue: 'downloads')
      end
    end

    it 'should publish using the content type serializer' do
      Sneakers::ContentType.register(
        content_type: 'application/json',
        serializer: ->(payload) { JSON.dump(payload) },
        deserializer: ->(_) {},
      )

      xchg = Object.new
      mock(xchg).publish('{"foo":"bar"}', { routing_key: 'downloads', content_type: 'application/json' })

      p = Sneakers::Publisher.new
      p.instance_variable_set(:@exchange, xchg)

      mock(p).ensure_connection! {}
      p.publish({ 'foo' => 'bar' }, to_queue: 'downloads', content_type: 'application/json')

      Sneakers::ContentType.reset!
    end

    it 'should publish using the content encoding encoder' do
      Sneakers::ContentEncoding.register(
        content_encoding: 'gzip',
        encoder: ->(payload) { gzip_compress(payload) },
        decoder: ->(_) {},
      )

      xchg = Object.new
      mock(xchg).publish(gzip_compress('foobar'), { routing_key: 'downloads', content_encoding: 'gzip' })

      p = Sneakers::Publisher.new
      p.instance_variable_set(:@exchange, xchg)

      mock(p).ensure_connection! {}
      p.publish('foobar', to_queue: 'downloads', content_encoding: 'gzip')

      Sneakers::ContentEncoding.reset!
    end
  end
end
