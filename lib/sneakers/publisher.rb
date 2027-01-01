module Sneakers
  class Publisher

    attr_reader :exchange, :channel

    def initialize(opts = {})
      @mutex = Mutex.new
      @opts = Sneakers::CONFIG.merge(opts)
    end

    def publish(msg, options = {})
      ensure_connection!
      to_queue = options.delete(:to_queue)
      options[:routing_key] ||= to_queue
      Sneakers.logger.info {"publishing <#{msg}> to [#{options[:routing_key]}]"}
      serialized_msg = Sneakers::ContentType.serialize(msg, options[:content_type])
      encoded_msg = Sneakers::ContentEncoding.encode(serialized_msg, options[:content_encoding])
      @exchange.publish(encoded_msg, options)
    end

    def ensure_connection!
      @mutex.synchronize do
        connect! unless connected?
      end
    end

  private
    def connect!
      # If we've already got a bunny object, use it.  This allows people to
      # specify all kinds of options we don't need to know about (e.g. for ssl).
      connection = @opts[:connection]
      if connection.respond_to?(:call)
        @bunny = connection.call
      else
        @bunny = connection || close_when_replaced(create_bunny_connection)
        @bunny.start
      end
      @channel = @bunny.create_channel
      @exchange = @channel.exchange(@opts[:exchange], **@opts[:exchange_options])
    end

    def connected?
      @bunny && @bunny.connected? && channel
    end

    def create_bunny_connection
      Bunny.new(@opts[:amqp], :vhost => @opts[:vhost],
                              :heartbeat => @opts[:heartbeat],
                              :properties => @opts.fetch(:properties, {}),
                              :logger => Sneakers::logger)
    end

    # Bunny reconnects the old connection too. Close it so we don't keep two open.
    def close_when_replaced(bunny)
      bunny.after_recovery_completed { bunny.close unless bunny == @bunny }
      bunny
    end
  end
end
